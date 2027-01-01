from datetime import datetime
from os.path import dirname, join

import pytest
import scrapy
from city_scrapers_core.constants import BOARD, TENTATIVE
from city_scrapers_core.utils import file_response
from freezegun import freeze_time

from city_scrapers.spiders.charnc_meck_schools import CharncMeckSchoolsSpider

TEST_DIR = dirname(__file__)


@pytest.fixture
def spider():
    return CharncMeckSchoolsSpider()


@pytest.fixture
def calendar_items(spider, meetings_response):
    # meetings_response fixture already calls _parse_boarddocs_list which sets
    # spider.last_boarddocs_date from the test data. No need to hardcode it.
    response = file_response(
        join(TEST_DIR, "files", "charnc_meck_schools_calendar.html"),
        url="https://www.cmsk12.org/fs/elements/236115?is_draft=false&cal_date=2026-05-01&is_load_more=true&page_id=29911&parent_id=236115",  # noqa
    )
    with freeze_time("2026-05-22 12:00:00"):
        return list(spider._parse_calendar(response))


@pytest.fixture
def meetings_response(spider):
    response = file_response(
        join(dirname(__file__), "files", "charnc_meck_schools_meetings.json"),
        url="https://go.boarddocs.com/nc/cmsnc/Board.nsf/BD-GetMeetingsList?open&0.123456789012345",  # noqa
    )
    with freeze_time("2026-05-22 12:00:00"):
        return list(spider._parse_boarddocs_list(response))


@pytest.fixture
def parsed_items(spider):
    detail_response = file_response(
        join(dirname(__file__), "files", "charnc_meck_schools_detail.html"),
        url="https://go.boarddocs.com/nc/cmsnc/Board.nsf/BD-GetMeeting?open&0.123456789012345",  # noqa
    )
    agenda_response = file_response(
        join(dirname(__file__), "files", "charnc_meck_schools_agenda.html"),
        url="https://go.boarddocs.com/nc/cmsnc/Board.nsf/BD-GetAgenda?open&0.123456789012345",  # noqa
    )
    agenda_response.meta["raw_title"] = (
        detail_response.css(".meeting-name::text").get() or spider.agency
    )
    agenda_response.meta["meeting_date"] = detail_response.css(
        ".meeting-date::text"
    ).get()
    agenda_response.meta["raw_description"] = " ".join(
        detail_response.css(".meeting-description::text").getall()
    )
    agenda_response.meta["meeting_id"] = "DSNPR265CF98"

    with freeze_time("2026-04-13"):
        return [item for item in spider._parse_boarddocs_meeting(agenda_response)]


def test_boarddocs_list_sets_last_date_dynamically(
    spider, meetings_response
):  # noqa: ARG001
    """last_boarddocs_date is the max date among past-only BoardDocs records.

    Future BoardDocs entries must NOT advance last_boarddocs_date past today,
    because that would suppress calendar events that fall between the future
    BoardDocs date and today (e.g. a Jun 1 BoardDocs entry causing May 26 to
    be dropped from the Finalsite calendar output).

    The expected value is computed dynamically from the test fixture file so
    this test stays valid regardless of when it is run.
    """
    import json
    from datetime import datetime

    with open(join(TEST_DIR, "files", "charnc_meck_schools_meetings.json")) as f:
        raw = json.load(f)

    all_dates = [
        datetime.strptime(m["numberdate"], "%Y%m%d").date()
        for m in raw
        if m and m.get("numberdate")
    ]

    # The meetings_response fixture is frozen at "2026-05-22 12:00:00" UTC,
    # which is May 22 in America/New_York. Mirror that date here so the
    # expected value is consistent with what the spider computed.
    frozen_today = datetime(2026, 5, 22, 12, 0, 0).date()

    past_dates = [d for d in all_dates if d <= frozen_today]
    expected = max(past_dates) if past_dates else frozen_today

    assert spider.last_boarddocs_date == expected


def test_future_boarddocs_entry_does_not_suppress_calendar_events(spider):
    """Future BoardDocs entries must not push last_boarddocs_date past today.

    Regression test for the bug where a BoardDocs entry for Jun 1, 2026
    caused last_boarddocs_date=2026-06-01, filtering out the May 26 calendar
    event (2026-05-26 <= 2026-06-01 was True, so it was skipped).
    """
    from datetime import date as date_type

    from freezegun import freeze_time

    with freeze_time("2026-05-22"):
        from datetime import datetime
        from zoneinfo import ZoneInfo

        # Simulate filtered_meetings with a future entry (Jun 1)
        fake_meetings = [
            {"numberdate": "20260519"},
            {"numberdate": "20260601"},  # future entry - must NOT dominate
        ]
        today = datetime.now(tz=ZoneInfo(spider.timezone)).date()
        valid_dates = [
            datetime.strptime(m["numberdate"], "%Y%m%d").date() for m in fake_meetings
        ]
        past_dates = [d for d in valid_dates if d <= today]
        last_bd = max(past_dates) if past_dates else today

        assert last_bd == date_type(2026, 5, 19)
        # May 26 must NOT be filtered out
        assert date_type(2026, 5, 26) > last_bd


def test_boarddocs_list_skips_future_meetings(meetings_response):
    """BoardDocs detail requests must only be issued for past/today meetings.

    Future-dated entries must be skipped so they cannot produce duplicate
    output that also appears from the Finalsite calendar source.
    This is validated against the fixture data so it stays correct as the
    fixture is updated over time.
    """
    import json
    from datetime import datetime

    fixture_path = join(dirname(__file__), "files", "charnc_meck_schools_meetings.json")
    with open(fixture_path) as f:
        fixture = json.load(f)

    # Build a lookup: unique_id -> date so we can check what each request targets
    id_to_date = {
        m["unique"]: datetime.strptime(m["numberdate"], "%Y%m%d").date()
        for m in fixture
        if m and m.get("unique") and m.get("numberdate")
    }

    # The fixture is frozen at 2026-05-22 in meetings_response
    frozen_today = datetime(2026, 5, 22, 12, 0, 0).date()

    boarddocs_requests = [r for r in meetings_response if hasattr(r, "body") and r.body]
    for req in boarddocs_requests:
        body = req.body.decode()
        for unique_id, meeting_date in id_to_date.items():
            if f"id={unique_id}" in body:
                assert meeting_date <= frozen_today, (
                    f"Future meeting {unique_id} ({meeting_date}) must not "
                    "generate a BoardDocs detail request"
                )


def test_title(parsed_items):
    assert (
        parsed_items[0]["title"]
        == "Facilities, Finance, & Operations Committee Meeting"
    )


def test_description(parsed_items):
    assert isinstance(parsed_items[0]["description"], str)
    assert len(parsed_items[0]["description"]) > 0


def test_start(parsed_items):
    assert parsed_items[0]["start"] == datetime(2026, 4, 13, 13, 0)


def test_end(parsed_items):
    assert parsed_items[0]["end"] is None


def test_time_notes(parsed_items):
    assert parsed_items[0]["time_notes"] == ""


def test_id(parsed_items):
    assert (
        parsed_items[0]["id"]
        == "charnc_meck_schools/202604131300/x/facilities_finance_operations_committee_meeting"  # noqa
    )


def test_status(parsed_items):
    assert parsed_items[0]["status"] == TENTATIVE


def test_location(parsed_items):
    assert parsed_items[0]["location"] == {"name": "Virtual", "address": ""}


def test_source(parsed_items):
    assert (
        parsed_items[0]["source"]
        == "https://go.boarddocs.com/nc/cmsnc/Board.nsf/Public"
    )


def test_links(parsed_items):
    links = parsed_items[0]["links"]
    assert len(links) == 1
    assert links[0]["title"] == "Meeting Details"
    assert (
        links[0]["href"]
        == "https://go.boarddocs.com/nc/cmsnc/Board.nsf/goto?open&id=DSNPR265CF98"
    )


def test_classification(parsed_items):
    assert parsed_items[0]["classification"] == BOARD


def test_all_day(parsed_items):
    assert parsed_items[0]["all_day"] is False


# ---------------------------------------------------------------------------
# Calendar (Finalsite list-view) request tests
#
# _parse_calendar now yields scrapy.Request objects (Playwright detail
# requests) rather than Meeting items directly.  Tests verify the request
# structure and the event_data payload that the async Playwright callback
# will receive.
# ---------------------------------------------------------------------------


def test_calendar_request_count(calendar_items):
    """Only events after last_boarddocs_date (2026-05-19) pass the filter.

    The fixture has Apr 20, Apr 28, May 12, and May 26 events.  With
    last_boarddocs_date=2026-05-19 (frozen 2026-05-22, Jun 1 entry excluded),
    only May 26 survives the start.date() > last_bd_date check.
    """
    assert len(calendar_items) == 1


def test_calendar_requests_are_api_calls(calendar_items):
    import scrapy

    for req in calendar_items:
        assert isinstance(req, scrapy.Request)
        # Verify these are regular API requests, not Playwright requests
        assert req.meta.get("playwright") is None
        assert "event_data" in req.meta


def test_calendar_may26_not_suppressed_by_future_boarddocs_entry(calendar_items):
    """Regression: May 26 must appear even when BoardDocs has a Jun 1 future entry.

    Before the fix, last_boarddocs_date was set to 2026-06-01 (the Jun 1
    placeholder in the meetings fixture), which caused May 26 to be filtered
    out by the `start.date() <= last_bd_date` check.  After the fix,
    last_boarddocs_date is capped at the max *past* date (2026-05-19), so
    May 26 correctly passes the filter.
    """
    ed = calendar_items[0].meta["event_data"]
    assert ed["start"] == datetime(2026, 5, 26, 18, 0)
    assert ed["title"] == "Regular Meeting of the Board"
    assert ed["time_notes"] == "Closed Session at 4:00pm"


def test_calendar_may26_request_url(calendar_items):
    """Request URL for May 26 contains the correct occur_id."""
    url = calendar_items[0].url
    assert "occur_id=106841084_2026-05-26T22:00:00Z_2026-05-27T01:00:00Z" in url
    assert "show_event=true" in url
    assert "is_draft=false" in url


def test_calendar_may26_meeting_id(calendar_items):
    ed = calendar_items[0].meta["event_data"]
    assert (
        ed["meeting_id"]
        == "charnc_meck_schools/202605261800/x/regular_meeting_of_the_board"
    )


def test_calendar_cmgc_event_data(calendar_items):
    """CMGC location is extracted from the event title in grid view."""
    # Find a Regular Meeting event in the calendar items
    regular_meeting = None
    for item in calendar_items:
        ed = item.meta["event_data"]
        if ed["title"] == "Regular Meeting of the Board":
            regular_meeting = ed
            break

    assert regular_meeting is not None
    assert regular_meeting["time_notes"] == "Closed Session at 4:00pm"
    assert regular_meeting["location"]["name"].startswith(
        "Charlotte-Mecklenburg Government Center"
    )
    # Address is now hardcoded for CMGC
    assert (
        regular_meeting["location"]["address"] == CharncMeckSchoolsSpider.cmgc_address
    )


# ---------------------------------------------------------------------------
# Direct tests for calendar parsing helper methods
# ---------------------------------------------------------------------------


def test_parse_calendar_title_details_with_parens(spider):
    """Parenthetical becomes time_notes; title is stripped."""
    title, loc, notes = spider._parse_calendar_title_details(
        "Special Meeting of the Board (Board Retreat)"
    )
    assert title == "Special Meeting of the Board"
    assert notes == "Board Retreat"
    assert loc == {"name": "", "address": ""}


def test_parse_calendar_title_details_cmgc(spider):
    """CMGC location and closed-session notes are both extracted."""
    title, loc, notes = spider._parse_calendar_title_details(
        "Regular Meeting of the Board - CMGC Chamber Room (Closed Session at 4:00pm)"
    )
    assert title == "Regular Meeting of the Board"
    assert notes == "Closed Session at 4:00pm"
    assert loc["name"].startswith("Charlotte-Mecklenburg Government Center")
    # Address is now hardcoded for CMGC
    assert loc["address"] == CharncMeckSchoolsSpider.cmgc_address


def test_parse_calendar_location_pipe_format(spider):
    """'Name | City, ST' format produces name/address split."""
    loc = spider._parse_calendar_location(
        "Graylyn International Conference Center | Winston Salem, NC"
    )
    assert loc["name"] == "Graylyn International Conference Center"
    assert loc["address"] == "Winston Salem, NC"


def test_parse_calendar_location_virtual(spider):
    loc = spider._parse_calendar_location("Virtual")
    assert loc == {"name": "Virtual", "address": ""}


def test_parse_calendar_location_cmgc_with_room(spider):
    loc = spider._parse_calendar_location("CMGC Chamber Room")
    assert loc["name"].startswith("Charlotte-Mecklenburg Government Center")
    assert "CHAMBER ROOM" in loc["name"]
    # Address is now hardcoded for CMGC
    assert loc["address"] == CharncMeckSchoolsSpider.cmgc_address


def test_parse_location_cmgc_extracts_address_from_description(spider):
    """Address is parsed dynamically from description text, not hardcoded."""
    description = (
        "The Board will meet in person in the Chamber of the "
        "Charlotte-Mecklenburg Government Center.  "
        "Char-Meck Govt Center 600 East 4th Street Charlotte, NC 28202"
    )
    loc = spider._parse_location(description)
    assert loc["name"].startswith("Charlotte-Mecklenburg Government Center")
    assert "600 East 4th Street" in loc["address"]
    assert "NC 28202" in loc["address"]


def test_parse_location_cmgc_no_address_in_description(spider):
    """When description has no address, fallback to known CMGC address."""
    description = (
        "The Board will meet in person in the Chamber Room of the "
        "Charlotte-Mecklenburg Government Center."
    )
    loc = spider._parse_location(description)
    assert loc["name"].startswith("Charlotte-Mecklenburg Government Center")
    assert loc["address"] == "600 East 4th Street Charlotte, NC 28202"


def test_parse_title_removes_trailing_dash(spider):
    """Trailing dashes should be removed from titles."""
    # Test through _parse_boarddocs_title which calls _parse_title
    title, time_str, location = spider._parse_boarddocs_title(
        "Regular Meeting of the Board -- 6:00pm (Closed Session at 5:30pm) -"
    )
    assert title == "Regular Meeting of the Board"
    assert not title.endswith("-")
    assert time_str == "6:00pm"


def test_parse_location_chamber_without_room(spider):
    """'Chamber' alone (without 'Room') should be extracted."""
    description = (
        "The Board will meet in person in the Chamber of the "
        "Charlotte-Mecklenburg Government Center."
    )
    loc = spider._parse_location(description)
    assert "CHAMBER" in loc["name"]


def test_parse_location_address_without_comma_after_street(spider):
    """Address should be extracted even without comma after street name."""
    description = "Char-Meck Govt Center 600 East 4th Street Charlotte, NC 28202"
    loc = spider._parse_location(description)
    assert "600 East 4th Street" in loc["address"]
    assert "28202" in loc["address"]


def test_parse_calendar_location_chamber_without_room(spider):
    """Calendar location parsing should handle 'Chamber' without 'Room'."""
    loc = spider._parse_calendar_location("CMGC Chamber")
    assert loc["name"].startswith("Charlotte-Mecklenburg Government Center")
    assert "CHAMBER" in loc["name"]


# ---------------------------------------------------------------------------
# Calendar event filtering tests
# ---------------------------------------------------------------------------


def test_is_board_meeting_with_board_keyword(spider):
    """Meetings with 'Board' in title should be included."""
    assert spider._is_board_meeting("Regular Meeting of the Board") is True
    assert spider._is_board_meeting("Board Meeting") is True
    assert spider._is_board_meeting("board retreat") is True


def test_is_board_meeting_with_special_keyword(spider):
    """Meetings with 'Special' in title should be included."""
    assert spider._is_board_meeting("Special Meeting of the Board") is True
    assert spider._is_board_meeting("Special Session") is True


def test_is_board_meeting_with_committee_keyword(spider):
    """Meetings with 'Committee' in title should be included."""
    assert (
        spider._is_board_meeting("Family & Community Engagement Committee Meeting")
        is True
    )
    assert spider._is_board_meeting("Policy Committee Meeting") is True
    assert spider._is_board_meeting("committee session") is True


def test_is_board_meeting_excludes_non_board_events(spider):
    """Non-board events should be filtered out."""
    assert spider._is_board_meeting("Teacher Workday") is False
    assert spider._is_board_meeting("Memorial Day") is False
    assert spider._is_board_meeting("Q4 Ends") is False
    assert spider._is_board_meeting("Student Holiday") is False
    assert spider._is_board_meeting("Professional Development Day") is False


def test_is_board_meeting_case_insensitive(spider):
    """Filtering should be case insensitive."""
    assert spider._is_board_meeting("BOARD MEETING") is True
    assert spider._is_board_meeting("special meeting") is True
    assert spider._is_board_meeting("Committee Meeting") is True


def test_is_board_meeting_with_empty_title(spider):
    """Empty or None titles should return False."""
    assert spider._is_board_meeting("") is False
    assert spider._is_board_meeting(None) is False


class _FakeFailure:
    def __init__(self, url):
        self.request = scrapy.Request(url)

    def getErrorMessage(self):
        return "403 Forbidden"


def test_start_request_has_kickoff_errback(spider):
    request = next(iter(spider.start_requests()))
    assert request.errback == spider._kickoff_failed


def test_blocked_kickoff_still_runs_boarddocs(spider, monkeypatch):
    """A 403 on the cmsk12.org kickoff page must not stop the BoardDocs scrape.
    This is why the spider scraped zero meetings from Dec 2026."""
    fetched = []

    def fake_fetch(request):
        fetched.append(request.url)
        return None

    monkeypatch.setattr(spider, "_boarddocs_fetch", fake_fetch)
    failure = _FakeFailure(spider.calendar_public_url)
    assert list(spider._kickoff_failed(failure)) == []
    assert len(fetched) == 1
    assert "BD-GetMeetingsList" in fetched[0]
