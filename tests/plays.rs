//! Past plays and airplay reports: `plays`, `plays_page`, `report` and `report_file`, against a
//! server on this machine.

#![allow(clippy::result_large_err)] // matches lib.rs — `AudDError` is intentionally rich

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use audd::{
    AudD, AudDBuilder, AudDError, AudDEvent, EventKind, StreamCallbackMatch, StreamCallbackSong,
    StreamPlay, StreamPlays, StreamPlaysOptions, StreamPlaysOrder, StreamPlaysPage,
    StreamReportFormat, StreamReportOptions, StreamReportRow,
};
use futures_util::TryStreamExt;
use serde_json::{json, Value};
use wiremock::matchers::any;
use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

const START: i64 = 1_797_724_800; // December 20, 2026, 00:00 UTC
const DAY: i64 = 86_400;

const CSV: &str = "radio_id,date,artist,title,album,label,isrc,upc,audio_id,plays,play_length\r\n\
7,2026-12-20,\"Alan Walker, A$AP Rocky\",Live Fast (PUBGM),Live Fast (PUBGM),MER Recordings,,,,14,1554\r\n";
const XLSX: &[u8] = b"PK\x03\x04\xff\xfe\x00\x80 not text";

/// A play with two songs, one without a length, and one of a song from the custom catalog.
fn samples() -> [Value; 3] {
    [
        json!({
            "play_id": "pl_47960ecf3bd0259a",
            "start_time": 1_797_762_703,
            "radio_id": 7,
            "timestamp": "2026-12-20 10:31:43",
            "play_length": 111,
            "results": [
                {
                    "score": 100,
                    "artist": "Alan Walker, A$AP Rocky",
                    "title": "Live Fast (PUBGM)",
                    "album": "Live Fast (PUBGM)",
                    "release_date": "2019-07-25",
                    "label": "MER Recordings",
                    "timecode": "00:42",
                    "song_link": "https://lis.tn/LiveFastPUBGM"
                },
                {
                    "score": 80,
                    "artist": "Somebody Else",
                    "title": "Live Fast (Cover)",
                    "timecode": "00:42"
                }
            ]
        }),
        json!({
            "play_id": "pl_1c05a7e2f4b8d913",
            "start_time": 1_797_762_962,
            "radio_id": 8,
            "timestamp": "2026-12-20 10:36:02",
            "play_length": null,
            "results": [
                {
                    "score": 87,
                    "artist": "Alan Walker, A$AP Rocky",
                    "title": "Live Fast (PUBGM)",
                    "album": "Live Fast (PUBGM)",
                    "release_date": "2019-07-25",
                    "label": "MER Recordings",
                    "timecode": "00:09",
                    "song_link": "https://lis.tn/LiveFastPUBGM",
                    "isrc": "NOG841903010",
                    "upc": "886447859193"
                }
            ]
        }),
        json!({
            "play_id": "pl_5e21bb07c96f3a48",
            "start_time": 1_797_763_215,
            "radio_id": 7,
            "timestamp": "2026-12-20 10:40:15",
            "play_length": 187,
            "results": [{"score": 100, "timecode": "00:31", "audio_id": 146}]
        }),
    ]
}

fn report_rows() -> Value {
    json!([
        {
            "radio_id": 7,
            "date": "2026-12-20",
            "artist": "Alan Walker, A$AP Rocky",
            "title": "Live Fast (PUBGM)",
            "album": "Live Fast (PUBGM)",
            "label": "MER Recordings",
            "isrc": "",
            "upc": "",
            "plays": 14,
            "play_length": 1554
        },
        {
            "radio_id": 7,
            "date": "2026-12-20",
            "artist": "",
            "title": "",
            "album": "",
            "label": "",
            "isrc": "",
            "upc": "",
            "audio_id": 146,
            "plays": 2,
            "play_length": 374
        },
        {
            "radio_id": 8,
            "date": "2026-12-20",
            "artist": "Alan Walker, A$AP Rocky",
            "title": "Live Fast (PUBGM)",
            "album": "Live Fast (PUBGM)",
            "label": "MER Recordings",
            "isrc": "NOG841903010",
            "upc": "886447859193",
            "plays": 3,
            "play_length": 0
        }
    ])
}

// ----- The server -----

fn success(result: Value) -> ResponseTemplate {
    ResponseTemplate::new(200).set_body_json(json!({"status": "success", "result": result}))
}

fn failure(code: i32, message: &str) -> ResponseTemplate {
    ResponseTemplate::new(200).set_body_json(json!({
        "status": "error",
        "error": {"error_code": code, "error_message": message}
    }))
}

fn page(plays: &[Value], next_cursor: Value) -> ResponseTemplate {
    success(json!({"plays": plays, "next_cursor": next_cursor}))
}

fn html(status: u16, body: &str) -> ResponseTemplate {
    ResponseTemplate::new(status).set_body_raw(body, "text/html; charset=utf-8")
}

/// The CSV file, with this `Content-Disposition`.
fn csv(disposition: &str) -> ResponseTemplate {
    ResponseTemplate::new(200)
        .set_body_raw(CSV, "text/csv; charset=utf-8")
        .insert_header("content-disposition", disposition)
}

/// Gives one answer after another, and refuses every request after the last one.
struct Answers(Mutex<VecDeque<ResponseTemplate>>);

impl Respond for Answers {
    fn respond(&self, _: &Request) -> ResponseTemplate {
        let next = self.0.lock().unwrap().pop_front();
        next.unwrap_or_else(|| ResponseTemplate::new(404))
    }
}

async fn serve(answers: Vec<ResponseTemplate>) -> (MockServer, AudD) {
    let server = MockServer::start().await;
    Mock::given(any())
        .respond_with(Answers(Mutex::new(answers.into())))
        .mount(&server)
        .await;
    let audd = client(&server.uri()).build().unwrap();
    (server, audd)
}

fn client(address: &str) -> AudDBuilder {
    AudD::builder("your-api-token")
        .api_base(address)
        .backoff_factor(0.0)
}

type Fields = BTreeMap<String, String>;

fn fields<const N: usize>(given: [(&str, &str); N]) -> Fields {
    given
        .map(|(name, value)| (name.to_string(), value.to_string()))
        .into()
}

/// The form fields of a request.
fn form(request: &Request) -> Fields {
    let content_type = request.headers["content-type"].to_str().unwrap();
    let boundary = content_type.split("boundary=").nth(1).unwrap();
    let body = std::str::from_utf8(&request.body).unwrap();
    let mut form = Fields::new();
    for part in body.split(&format!("--{boundary}")) {
        // What's before the first field and after the last one isn't a field.
        let Some((head, value)) = part.split_once("\r\n\r\n") else {
            continue;
        };
        let name = head.split('"').nth(1).unwrap();
        let value = value.strip_suffix("\r\n").unwrap();
        let before = form.insert(name.to_string(), value.to_string());
        assert_eq!(before, None, "{name} was sent twice");
    }
    form
}

/// What the server was asked for with this method, without the token.
async fn asked(server: &MockServer, method: &str) -> Vec<Fields> {
    let mut asked = Vec::new();
    for request in server.received_requests().await.unwrap() {
        assert_eq!(request.method.as_str(), "POST");
        assert_eq!(request.url.path(), format!("/{method}/"));
        let mut fields = form(&request);
        assert_eq!(fields.remove("api_token").unwrap(), "your-api-token");
        asked.push(fields);
    }
    asked
}

/// Reads all the plays, and returns their IDs.
async fn read_all(mut plays: StreamPlays) -> Result<Vec<String>, AudDError> {
    let mut ids = Vec::new();
    while let Some(play) = plays.next().await {
        ids.push(play?.play_id.unwrap());
    }
    Ok(ids)
}

async fn any_page(audd: &AudD) -> Result<StreamPlaysPage, AudDError> {
    let options = StreamPlaysOptions::default();
    audd.streams().plays_page(options, None).await
}

fn any_plays(audd: &AudD) -> StreamPlays {
    let options = StreamPlaysOptions::default();
    audd.streams().plays(options).unwrap()
}

async fn any_report(audd: &AudD) -> Result<Vec<StreamReportRow>, AudDError> {
    let options = StreamReportOptions::new(START, START + DAY);
    audd.streams().report(options).await
}

// ----- One page of plays -----

#[tokio::test]
async fn a_page_has_typed_plays() {
    let (server, audd) = serve(vec![page(&samples(), json!("abc"))]).await;
    let options = StreamPlaysOptions::default()
        .radio_ids([7, 8])
        .from_time(START)
        .to_time(START + DAY)
        .order(StreamPlaysOrder::Desc)
        .page_size(3);
    let page = audd.streams().plays_page(options, None).await.unwrap();
    assert_eq!(
        asked(&server, "getStreamPlays").await,
        [fields([
            ("radio_id", "7,8"),
            ("from_time", "1797724800"),
            ("to_time", "1797811200"),
            ("order", "desc"),
            ("limit", "3"),
        ])]
    );
    assert_eq!(page.next_cursor.as_deref(), Some("abc"));
    assert_eq!(page.extras, HashMap::new());
    let [first, second, third] = &page.plays[..] else {
        panic!("not three plays: {:?}", page.plays);
    };

    assert_eq!(first.play_id.as_deref(), Some("pl_47960ecf3bd0259a"));
    assert_eq!(first.start_time, Some(1_797_762_703));
    assert_eq!(first.radio_id, Some(7));
    assert_eq!(first.timestamp.as_deref(), Some("2026-12-20 10:31:43"));
    assert_eq!(first.play_length, Some(111));
    let artist = first.song.artist.as_deref();
    assert_eq!(artist, Some("Alan Walker, A$AP Rocky"));
    assert_eq!(first.song.title.as_deref(), Some("Live Fast (PUBGM)"));
    assert_eq!(first.song.release_date.as_deref(), Some("2019-07-25"));
    assert_eq!(first.alternatives.len(), 1);
    let other = &first.alternatives[0];
    assert_eq!(other.title.as_deref(), Some("Live Fast (Cover)"));

    assert_eq!(second.play_length, None);
    assert_eq!(second.song.isrc.as_deref(), Some("NOG841903010"));
    assert_eq!(second.song.upc.as_deref(), Some("886447859193"));
    assert!(second.alternatives.is_empty());

    assert_eq!(third.song.audio_id, Some(146));
    assert_eq!(third.song.artist, None);

    for (play, sample) in page.plays.iter().zip(samples()) {
        assert_eq!(play.extras, HashMap::new());
        assert_eq!(play.raw_response, sample);
    }
}

#[tokio::test]
async fn a_page_is_requested_only_with_what_was_given() {
    let (server, audd) = serve(vec![page(&[], json!(null)), success(json!({}))]).await;
    assert_eq!(any_page(&audd).await.unwrap(), StreamPlaysPage::default());
    let options = StreamPlaysOptions::default();
    let next = audd.streams().plays_page(options, Some("abc")).await;
    assert_eq!(next.unwrap(), StreamPlaysPage::default());
    assert_eq!(
        asked(&server, "getStreamPlays").await,
        [fields([]), fields([("cursor", "abc")])]
    );
}

#[tokio::test]
async fn a_page_with_unexpected_values_is_read_as_far_as_possible() {
    let odd = json!({
        "play_id": 5,
        "start_time": "1797762703",
        "radio_id": "7",
        "timestamp": 1,
        "play_length": "long",
        "results": ["no song", {"score": "87", "artist": 50, "title": ["x"]}],
        "new_field": {"a": 1}
    });
    let without_a_song = json!({"play_id": "pl_1", "start_time": {}, "results": "none"});
    let (_server, audd) = serve(vec![
        success(json!({
            "plays": ["no play", null, 5, odd, without_a_song],
            "next_cursor": "",
            "total": 2
        })),
        success(json!({"plays": "none", "next_cursor": 5})),
        success(json!({"plays": null, "next_cursor": {}})),
        success(json!(null)),
        success(json!(["x"])),
        success(json!("x")),
        ResponseTemplate::new(200).set_body_json(json!({"status": "success"})),
    ])
    .await;

    let page = any_page(&audd).await.unwrap();
    assert_eq!(page.next_cursor, None, "an empty cursor is none");
    assert_eq!(
        page.extras,
        HashMap::from([("total".to_string(), json!(2))])
    );
    let expected = [
        StreamPlay {
            play_id: Some("5".into()),
            start_time: Some(1_797_762_703),
            radio_id: Some(7),
            timestamp: Some("1".into()),
            song: StreamCallbackSong {
                score: Some(87),
                artist: Some("50".into()),
                ..Default::default()
            },
            extras: HashMap::from([("new_field".into(), json!({"a": 1}))]),
            raw_response: odd,
            ..Default::default()
        },
        StreamPlay {
            play_id: Some("pl_1".into()),
            raw_response: without_a_song,
            ..Default::default()
        },
    ];
    assert_eq!(page.plays, expected);

    let page = any_page(&audd).await.unwrap();
    assert!(page.plays.is_empty());
    assert_eq!(page.next_cursor.as_deref(), Some("5"));
    for _ in 0..5 {
        assert_eq!(any_page(&audd).await.unwrap(), StreamPlaysPage::default());
    }
}

#[test]
fn code_for_a_match_works_with_a_play() {
    fn title(found: &StreamCallbackMatch) -> Option<&str> {
        found.song.title.as_deref()
    }
    let [mut sample, _, _] = samples();
    sample["new_field"] = json!(1);
    let play: StreamPlay = serde_json::from_value(sample.clone()).unwrap();
    assert_eq!(title(&play.clone().into()), Some("Live Fast (PUBGM)"));

    // The same as from a callback, where a match has no ID and no start time.
    let mut callback = sample.clone();
    callback.as_object_mut().unwrap().remove("play_id");
    callback.as_object_mut().unwrap().remove("start_time");
    let mut expected: StreamCallbackMatch = serde_json::from_value(callback).unwrap();
    expected.raw_response = sample;
    assert_eq!(StreamCallbackMatch::from(play), expected);
}

#[test]
fn plays_and_rows_can_be_saved_as_json() {
    let [mut first, _, third] = samples();
    first["new_field"] = json!({"a": 1});
    let page = json!({"plays": [first, third], "next_cursor": "abc", "total": 2});
    let read: StreamPlaysPage = serde_json::from_value(page.clone()).unwrap();
    assert_eq!(serde_json::to_value(read).unwrap(), page);

    let read: Vec<StreamReportRow> = serde_json::from_value(report_rows()).unwrap();
    assert_eq!(serde_json::to_value(read).unwrap(), report_rows());

    // Without a value, the optional fields are left out.
    let read = serde_json::to_value(StreamPlaysPage::default()).unwrap();
    assert_eq!(read, json!({"plays": []}));
    let read = serde_json::to_value(StreamPlay::default()).unwrap();
    assert_eq!(read, json!({"results": [{}]}));
    let row = serde_json::to_value(StreamReportRow::default()).unwrap();
    let texts = ["artist", "title", "album", "label", "isrc", "upc"].map(|name| (name, json!("")));
    let numbers = ["plays", "play_length"].map(|name| (name, json!(0)));
    let expected: HashMap<&str, Value> = texts.into_iter().chain(numbers).collect();
    assert_eq!(row, json!(expected));
}

#[tokio::test]
async fn errors_are_the_same_as_for_other_calls() {
    let too_long = "from `from_time` to `to_time` can be at most 92 days.";
    let answers = || {
        vec![
            failure(612, too_long),
            failure(904, "not available with your api_token"),
            html(200, "<html>Sign in to this network</html>"),
            html(404, "<html>404</html>"),
        ]
    };
    let mut errors = Vec::new();
    let (_server, audd) = serve(answers()).await;
    for _ in answers() {
        errors.push(any_page(&audd).await.unwrap_err());
    }
    let (_server, audd) = serve(answers()).await;
    for _ in answers() {
        errors.push(any_report(&audd).await.unwrap_err());
    }
    for errors in errors.chunks(4) {
        assert!(errors[0].is_invalid_request());
        assert_eq!(errors[0].to_string(), format!("[#612] {too_long}"));
        assert!(errors[1].is_subscription());
        assert!(matches!(errors[2], AudDError::Serialization { .. }));
        assert!(errors[3].to_string().starts_with("HTTP 404"));
    }
}

// ----- Streams and times that can't be right -----

/// What each of the four methods says to these options.
async fn refusals(
    audd: &AudD,
    plays: StreamPlaysOptions,
    report: StreamReportOptions,
) -> [AudDError; 4] {
    let streams = audd.streams();
    let csv = StreamReportFormat::Csv;
    [
        streams.plays(plays.clone()).unwrap_err(),
        streams.plays_page(plays, None).await.unwrap_err(),
        streams.report(report.clone()).await.unwrap_err(),
        streams.report_file(report, csv).await.unwrap_err(),
    ]
}

#[tokio::test]
async fn an_empty_list_of_streams_is_refused() {
    let (server, audd) = serve(vec![]).await;
    let plays = StreamPlaysOptions::default().radio_ids([]);
    let report = StreamReportOptions::new(START, START + DAY).radio_ids([]);
    for error in refusals(&audd, plays, report).await {
        assert!(error.is_invalid_request());
        assert!(error.to_string().contains("radio_ids is empty"), "{error}");
    }
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn milliseconds_are_refused() {
    let (server, audd) = serve(vec![page(&[], json!(null)), success(json!({}))]).await;
    for (from, to, wrong) in [
        (START * 1000, START + DAY, "from_time"),
        (START, (START + DAY) * 1000, "to_time"),
        (-START * 1000, START, "from_time"),
        (START, 100_000_000_001, "to_time"),
        (-100_000_000_001, START, "from_time"),
    ] {
        let plays = StreamPlaysOptions::default().from_time(from).to_time(to);
        let report = StreamReportOptions::new(from, to);
        for error in refusals(&audd, plays, report).await {
            assert!(error.is_invalid_request());
            let text = error.to_string();
            assert!(text.contains(wrong), "{text}");
            assert!(text.contains("in milliseconds?"), "{text}");
        }
    }
    assert!(server.received_requests().await.unwrap().is_empty());

    // The first and the last time that count as seconds.
    let (first, last) = (-100_000_000_000, 100_000_000_000);
    let plays = StreamPlaysOptions::default().from_time(first).to_time(last);
    audd.streams().plays_page(plays, None).await.unwrap();
    let report = StreamReportOptions::new(first, last);
    audd.streams().report(report).await.unwrap();
    for request in server.received_requests().await.unwrap() {
        assert_eq!(form(&request)["from_time"], "-100000000000");
        assert_eq!(form(&request)["to_time"], "100000000000");
    }
}

#[tokio::test]
async fn plays_refuses_more_than_100_years() {
    let (server, audd) = serve(vec![]).await;
    let options = StreamPlaysOptions::default().from_time(START);
    let century = START + 36_525 * DAY;
    for options in [
        options.clone().to_time(9_999_999_999), // meant as "no end"
        options.clone().to_time(century + 1),
        StreamPlaysOptions::default().from_time(-1_500_000_000), // 1922, until now
    ] {
        let error = audd.streams().plays(options).unwrap_err();
        assert!(error.is_invalid_request());
        let text = error.to_string();
        assert!(text.contains("more than 100 years apart"), "{text}");
        assert!(text.contains("Leave out to_time"), "{text}");
    }
    assert!(audd.streams().plays(options.to_time(century)).is_ok());
    assert!(server.received_requests().await.unwrap().is_empty());
}

// ----- All the plays -----

#[tokio::test]
async fn plays_goes_through_all_the_pages() {
    let [first, second, third] = samples();
    let (server, audd) = serve(vec![
        page(&[first, second], json!("one")),
        page(&[], json!("two")),
        page(&[third], json!(null)),
    ])
    .await;
    let options = StreamPlaysOptions::default()
        .radio_ids([7])
        .from_time(START)
        .to_time(START + DAY)
        .page_size(2);
    let mut plays = audd.streams().plays(options).unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(asked(&server, "getStreamPlays").await.len(), 0);

    for id in ["pl_47960ecf3bd0259a", "pl_1c05a7e2f4b8d913"] {
        let play = plays.next().await.unwrap().unwrap();
        assert_eq!(play.play_id.as_deref(), Some(id));
        assert_eq!(play.song.title.as_deref(), Some("Live Fast (PUBGM)"));
    }
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(asked(&server, "getStreamPlays").await.len(), 1);

    // The page without plays isn't the end.
    let play = plays.next().await.unwrap().unwrap();
    assert_eq!(play.play_id.as_deref(), Some("pl_5e21bb07c96f3a48"));
    assert!(plays.next().await.is_none());
    assert!(plays.next().await.is_none());
    assert_eq!(
        asked(&server, "getStreamPlays").await,
        [
            fields([
                ("radio_id", "7"),
                ("from_time", "1797724800"),
                ("to_time", "1797811200"),
                ("order", "asc"),
                ("limit", "2"),
            ]),
            fields([("cursor", "one"), ("limit", "2")]),
            fields([("cursor", "two"), ("limit", "2")]),
        ]
    );
}

#[tokio::test]
async fn plays_leaves_missing_times_to_the_api() {
    let one = &samples()[..1];
    let (server, audd) = serve(vec![
        page(one, json!("")),
        success(json!({"plays": one})),
        page(one, json!(null)),
    ])
    .await;
    for options in [
        StreamPlaysOptions::default(),
        StreamPlaysOptions::default().to_time(START),
        StreamPlaysOptions::default().order(StreamPlaysOrder::Desc),
    ] {
        let plays = audd.streams().plays(options).unwrap();
        assert_eq!(read_all(plays).await.unwrap(), ["pl_47960ecf3bd0259a"]);
    }
    let until = fields([
        ("to_time", "1797724800"),
        ("order", "asc"),
        ("limit", "100"),
    ]);
    assert_eq!(
        asked(&server, "getStreamPlays").await,
        [
            fields([("order", "asc"), ("limit", "100")]),
            until,
            fields([("order", "desc"), ("limit", "100")]),
        ]
    );
}

#[tokio::test]
async fn a_long_range_is_split() {
    let plays = samples();
    let end = START + 400 * DAY + 5;
    let mut borders: Vec<i64> = (0..5).map(|part| START + part * 90 * DAY).collect();
    borders.push(end);
    let mut parts: Vec<(String, String)> = borders
        .windows(2)
        .map(|part| (part[0].to_string(), part[1].to_string()))
        .collect();
    for (name, order) in [
        ("asc", StreamPlaysOrder::Asc),
        ("desc", StreamPlaysOrder::Desc),
    ] {
        let (server, audd) = serve(vec![
            page(&plays[..1], json!(null)),
            page(&[], json!("more")), // the second part has two pages
            page(&[], json!(null)),
            page(&[], json!(null)),
            page(&[], json!(null)),
            page(&plays[1..2], json!(null)),
        ])
        .await;
        let options = StreamPlaysOptions::default()
            .radio_ids([7, 8])
            .from_time(START)
            .to_time(end)
            .order(order)
            .page_size(10);
        let ids = read_all(audd.streams().plays(options).unwrap()).await;
        assert_eq!(
            ids.unwrap(),
            ["pl_47960ecf3bd0259a", "pl_1c05a7e2f4b8d913"],
            "a part without plays isn't the end"
        );
        let mut expected: Vec<Fields> = parts
            .iter()
            .map(|(from, to)| {
                fields([
                    ("radio_id", "7,8"),
                    ("from_time", from),
                    ("to_time", to),
                    ("order", name),
                    ("limit", "10"),
                ])
            })
            .collect();
        expected.insert(2, fields([("cursor", "more"), ("limit", "10")]));
        assert_eq!(asked(&server, "getStreamPlays").await, expected);
        parts.reverse();
    }
}

#[tokio::test]
async fn only_a_range_of_more_than_91_days_is_split() {
    for (length, parts) in [
        (90 * DAY + 5, vec![90 * DAY + 5]),
        (91 * DAY, vec![91 * DAY]),
        (91 * DAY + 1, vec![90 * DAY, DAY + 1]),
        (180 * DAY + 5, vec![90 * DAY, 90 * DAY + 5]),
        (181 * DAY, vec![90 * DAY, 91 * DAY]),
        (181 * DAY + 1, vec![90 * DAY, 90 * DAY, DAY + 1]),
    ] {
        let (server, audd) = serve(vec![page(&[], json!(null)); 3]).await;
        let options = StreamPlaysOptions::default()
            .from_time(START)
            .to_time(START + length);
        let plays = audd.streams().plays(options).unwrap();
        assert!(read_all(plays).await.unwrap().is_empty());
        let lengths: Vec<i64> = asked(&server, "getStreamPlays")
            .await
            .iter()
            .map(|part| {
                let time = |name| part[name].parse::<i64>().unwrap();
                time("to_time") - time("from_time")
            })
            .collect();
        assert_eq!(lengths, parts);
    }
}

#[tokio::test]
async fn a_range_until_now_has_no_end_of_its_own() {
    // The start was worked out 5 seconds ago. Those 5 seconds aren't a part of their own.
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    let from = i64::try_from(now.as_secs()).unwrap() - 180 * DAY - 5;
    let border = (from + 90 * DAY).to_string();
    for (name, order) in [
        ("asc", StreamPlaysOrder::Asc),
        ("desc", StreamPlaysOrder::Desc),
    ] {
        let (server, audd) = serve(vec![page(&[], json!(null)); 2]).await;
        let options = StreamPlaysOptions::default().from_time(from).order(order);
        let plays = audd.streams().plays(options).unwrap();
        assert!(read_all(plays).await.unwrap().is_empty());
        let mut expected = [
            fields([
                ("from_time", &from.to_string()),
                ("to_time", &border),
                ("order", name),
                ("limit", "100"),
            ]),
            fields([("from_time", &border), ("order", name), ("limit", "100")]),
        ];
        if name == "desc" {
            expected.reverse();
        }
        assert_eq!(asked(&server, "getStreamPlays").await, expected);
    }
}

#[tokio::test]
async fn an_error_ends_the_plays() {
    let (server, audd) = serve(vec![
        page(&samples()[..1], json!("one")),
        failure(900, "the token isn't active"),
    ])
    .await;
    let mut plays = any_plays(&audd);
    assert!(plays.next().await.unwrap().is_ok());
    let error = plays.next().await.unwrap().unwrap_err();
    assert!(error.is_authentication(), "{error}");
    assert!(plays.next().await.is_none());
    assert!(plays.next().await.is_none());
    assert_eq!(asked(&server, "getStreamPlays").await.len(), 2);
}

#[tokio::test]
async fn every_page_is_requested_with_the_current_token() {
    let [first, second, _] = samples();
    let (server, audd) = serve(vec![
        page(&[first], json!("one")),
        page(&[second], json!(null)),
    ])
    .await;
    let mut plays = any_plays(&audd);
    plays.next().await.unwrap().unwrap();
    audd.set_api_token("new-token").unwrap();
    plays.next().await.unwrap().unwrap();
    let requests = server.received_requests().await.unwrap();
    let requests: Vec<Fields> = requests.iter().map(form).collect();
    assert_eq!(requests[0]["api_token"], "your-api-token");
    assert_eq!(requests[1]["api_token"], "new-token");
}

#[tokio::test]
async fn plays_can_be_read_in_another_task() {
    let (_server, audd) = serve(vec![page(&samples(), json!(null))]).await;
    let plays = any_plays(&audd);
    drop(audd);
    let plays: Vec<StreamPlay> = tokio::spawn(plays.try_collect()).await.unwrap().unwrap();
    assert_eq!(plays.len(), 3);
}

#[tokio::test]
async fn an_interrupted_read_goes_on_where_it_was() {
    let slow = page(&samples(), json!(null)).set_delay(Duration::from_secs(1));
    let (server, audd) = serve(vec![slow]).await;
    let mut plays = any_plays(&audd);
    tokio::select! {
        biased; // the timer first, also after a moment in which the machine was busy
        () = tokio::time::sleep(Duration::from_millis(20)) => {}
        _ = plays.next() => panic!("the server doesn't answer within a second"),
    }
    assert_eq!(read_all(plays).await.unwrap().len(), 3);
    assert_eq!(asked(&server, "getStreamPlays").await.len(), 1);
}

// ----- The report -----

#[tokio::test]
async fn a_report_has_typed_rows() {
    let (server, audd) = serve(vec![
        success(json!({"rows": report_rows()})),
        success(json!({"rows": []})),
    ])
    .await;
    let options = StreamReportOptions::new(START, START + DAY);
    let rows = audd.streams().report(options.clone()).await.unwrap();
    let song = StreamReportRow {
        date: Some("2026-12-20".into()),
        artist: "Alan Walker, A$AP Rocky".into(),
        title: "Live Fast (PUBGM)".into(),
        album: "Live Fast (PUBGM)".into(),
        label: "MER Recordings".into(),
        ..Default::default()
    };
    let expected = [
        StreamReportRow {
            radio_id: Some(7),
            plays: 14,
            play_length: 1554,
            ..song.clone()
        },
        StreamReportRow {
            radio_id: Some(7),
            date: Some("2026-12-20".into()),
            audio_id: Some(146),
            plays: 2,
            play_length: 374,
            ..Default::default()
        },
        StreamReportRow {
            radio_id: Some(8),
            isrc: "NOG841903010".into(),
            upc: "886447859193".into(),
            plays: 3,
            ..song
        },
    ];
    assert_eq!(rows, expected);

    let options = options
        .radio_ids([7, 8])
        .group_by("song,day")
        .timezone("Europe/Berlin");
    assert!(audd.streams().report(options).await.unwrap().is_empty());
    assert_eq!(
        asked(&server, "getStreamReport").await,
        [
            fields([("from_time", "1797724800"), ("to_time", "1797811200")]),
            fields([
                ("from_time", "1797724800"),
                ("to_time", "1797811200"),
                ("radio_id", "7,8"),
                ("group_by", "song,day"),
                ("timezone", "Europe/Berlin"),
            ]),
        ]
    );
}

#[tokio::test]
async fn a_report_with_unexpected_values_is_read_as_far_as_possible() {
    let odd = json!({
        "radio_id": "7",
        "date": null,
        "artist": "A",
        "title": null,
        "album": ["x"],
        "upc": 886_447_859_193_i64,
        "audio_id": "146",
        "plays": "3",
        "play_length": null,
        "new_field": 1
    });
    let (_server, audd) = serve(vec![
        success(json!({"rows": ["no row", odd, null, {}]})),
        success(json!({"rows": {}})),
        success(json!({})),
        success(json!(null)),
        success(json!(["x"])),
        success(json!("x")),
    ])
    .await;
    let expected = [
        StreamReportRow {
            radio_id: Some(7),
            artist: "A".into(),
            upc: "886447859193".into(),
            audio_id: Some(146),
            plays: 3,
            extras: HashMap::from([("new_field".into(), json!(1))]),
            ..Default::default()
        },
        StreamReportRow::default(),
    ];
    assert_eq!(any_report(&audd).await.unwrap(), expected);
    for _ in 0..5 {
        assert!(any_report(&audd).await.unwrap().is_empty());
    }
}

// ----- The report as a file -----

#[tokio::test]
async fn a_report_file_has_its_bytes_and_its_name() {
    let excel = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet";
    let (server, audd) = serve(vec![
        csv("attachment; filename=\"audd-airplay-20261220-20261220.csv\""),
        ResponseTemplate::new(200).set_body_raw(XLSX, excel),
    ])
    .await;
    let streams = audd.streams();
    let options = StreamReportOptions::new(START, START + DAY).timezone("UTC");
    let file = streams.report_file(options.clone(), StreamReportFormat::Csv);
    let file = file.await.unwrap();
    assert_eq!(file.content, CSV.as_bytes());
    assert_eq!(file.filename, "audd-airplay-20261220-20261220.csv");
    let shown = format!("{file:?}");
    assert!(shown.contains(&file.filename), "{shown}");
    assert!(
        shown.contains(&format!("{} bytes", CSV.len())),
        "only how many bytes, not the bytes: {shown}"
    );

    let options = options.radio_ids([7]).group_by("song");
    let file = streams.report_file(options, StreamReportFormat::Xlsx);
    let file = file.await.unwrap();
    assert_eq!(file.content, XLSX);
    assert_eq!(file.filename, "audd-airplay.xlsx");
    assert_eq!(
        asked(&server, "getStreamReport").await,
        [
            fields([
                ("from_time", "1797724800"),
                ("to_time", "1797811200"),
                ("timezone", "UTC"),
                ("format", "csv"),
            ]),
            fields([
                ("from_time", "1797724800"),
                ("to_time", "1797811200"),
                ("timezone", "UTC"),
                ("radio_id", "7"),
                ("group_by", "song"),
                ("format", "xlsx"),
            ]),
        ]
    );
}

/// Asks for a CSV file, and gets this answer.
async fn file_from(answer: ResponseTemplate) -> Result<audd::StreamReportFile, AudDError> {
    let (_server, audd) = serve(vec![answer]).await;
    let options = StreamReportOptions::new(START, START + DAY);
    let format = StreamReportFormat::Csv;
    audd.streams().report_file(options, format).await
}

#[tokio::test]
async fn the_name_of_a_file_has_no_folder() {
    for (disposition, name) in [
        ("attachment; filename=plain.csv", "plain.csv"),
        ("attachment;filename=\"name.csv\";size=5", "name.csv"),
        ("attachment; filename=\"../../etc/name.csv\"", "name.csv"),
        ("attachment; filename=\"C:\\reports\\name.csv\"", "name.csv"),
        ("attachment; filename=\"/a\\b/c\\name.csv\"", "name.csv"),
        ("attachment; filename=\" ..name.csv. \"", "name.csv"),
        ("attachment; filename=\"reports/\"", "audd-airplay.csv"),
        ("attachment; filename=\"..\"", "audd-airplay.csv"),
        ("attachment; filename=\" . . \"", "audd-airplay.csv"),
        ("attachment; filename=\"\"", "audd-airplay.csv"),
        ("attachment", "audd-airplay.csv"),
        (";;;", "audd-airplay.csv"),
        ("", "audd-airplay.csv"),
    ] {
        let file = file_from(csv(disposition)).await.unwrap();
        assert_eq!(file.filename, name, "{disposition}");
    }
}

#[tokio::test]
async fn only_a_file_is_a_file() {
    let json_as = |status, body: &str| {
        ResponseTemplate::new(status).set_body_raw(body, "application/json; charset=utf-8")
    };
    let error = r#"{"status": "error", "error": {"error_code": 906, "error_message": "no"}}"#;
    let capitals = ResponseTemplate::new(200).set_body_raw(error, "Application/JSON ; charset=x");
    for answer in [json_as(200, error), json_as(400, error), capitals] {
        let answer = answer.insert_header("x-request-id", "request-1");
        let error = file_from(answer).await.unwrap_err();
        assert!(error.is_invalid_request(), "{error}");
        assert_eq!(error.error_code(), Some(906));
        assert_eq!(error.request_id(), Some("request-1"));
    }

    let web_page = "<html>Sign in to this network</html>";
    let rows = r#"{"status": "success", "result": {"rows": []}}"#;
    let cut_off = r#"{"status": "succ"#;
    let without_a_type = ResponseTemplate::new(200).set_body_bytes(CSV);
    for (answer, got, body) in [
        (html(200, web_page), "text/html", web_page),
        (json_as(200, rows), "application/json", rows),
        (json_as(200, "{}"), "application/json", "{}"),
        (json_as(200, cut_off), "application/json", cut_off),
        (without_a_type, "no content type", CSV),
    ] {
        match file_from(answer).await.unwrap_err() {
            AudDError::Serialization { message, raw_text } => {
                assert!(message.contains("a csv file"), "{message}");
                assert!(message.contains(got), "{message}");
                assert_eq!(raw_text, body);
            }
            other => panic!("{got}: {other:?}"),
        }
    }

    let gone = ResponseTemplate::new(404).set_body_raw(CSV, "text/csv");
    for answer in [html(404, web_page), json_as(404, "{}"), gone] {
        match file_from(answer).await.unwrap_err() {
            AudDError::Server { http_status, .. } => assert_eq!(http_status, 404),
            other => panic!("{other:?}"),
        }
    }
}

// ----- What the four have in common with the other calls -----

#[derive(Debug, Clone, Copy)]
enum Call {
    List,
    Plays,
    PlaysPage,
    Report,
    ReportFile,
}

const NEW_CALLS: [Call; 4] = [Call::Plays, Call::PlaysPage, Call::Report, Call::ReportFile];

impl Call {
    fn method(self) -> &'static str {
        match self {
            Self::List => "getStreams",
            Self::Plays | Self::PlaysPage => "getStreamPlays",
            Self::Report | Self::ReportFile => "getStreamReport",
        }
    }

    fn answer(self) -> ResponseTemplate {
        match self {
            Self::List => success(json!([])),
            Self::Plays | Self::PlaysPage => page(&samples(), json!(null)),
            Self::Report => success(json!({"rows": report_rows()})),
            Self::ReportFile => csv("attachment"),
        }
    }

    /// Makes the call, and reads the whole answer.
    async fn run(self, audd: &AudD) -> Result<(), AudDError> {
        match self {
            Self::List => audd.streams().list().await.map(drop),
            Self::Plays => read_all(any_plays(audd)).await.map(drop),
            Self::PlaysPage => any_page(audd).await.map(drop),
            Self::Report => any_report(audd).await.map(drop),
            Self::ReportFile => {
                let options = StreamReportOptions::new(START, START + DAY);
                let format = StreamReportFormat::Csv;
                let file = audd.streams().report_file(options, format).await;
                file.map(drop)
            }
        }
    }
}

#[tokio::test]
async fn a_failed_request_is_sent_again() {
    for call in NEW_CALLS {
        let (server, audd) = serve(vec![
            ResponseTemplate::new(429),
            ResponseTemplate::new(502),
            call.answer(),
        ])
        .await;
        call.run(&audd).await.unwrap();
        let asked = asked(&server, call.method()).await;
        assert_eq!(asked.len(), 3, "{call:?}");
        assert_eq!(asked[0], asked[1], "{call:?}");
        assert_eq!(asked[0], asked[2], "{call:?}");
    }
}

/// How long a call waits for a server that never answers, with all of its attempts.
async fn patience(call: Call, client: AudDBuilder) -> Duration {
    // `MockServer::start()` would lend a server that another test uses afterwards, and a request
    // that was given up here could still arrive there.
    let server = MockServer::builder().start().await;
    let never = ResponseTemplate::new(200).set_delay(Duration::from_secs(86_400));
    Mock::given(any()).respond_with(never).mount(&server).await;
    let client = client.api_base(server.uri()).backoff_factor(0.0);
    let audd = client.build().unwrap();
    let started = tokio::time::Instant::now();
    let running = tokio::spawn(async move { call.run(&audd).await });
    while server.received_requests().await.unwrap().is_empty() && !running.is_finished() {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    // From here on, the clock jumps to the next moment that something waits for.
    tokio::time::pause();
    let error = running.await.unwrap().unwrap_err();
    let waited = started.elapsed();
    tokio::time::resume();
    assert!(matches!(error, AudDError::Connection { .. }), "{error}");
    waited
}

#[tokio::test]
async fn every_attempt_waits_longer_than_the_server() {
    let standard = || AudD::builder("your-api-token").max_attempts(1);
    let impatient = |attempts| {
        let client = reqwest::Client::builder().timeout(Duration::from_millis(50));
        AudD::builder("your-api-token")
            .max_attempts(attempts)
            .reqwest_client(client.build().unwrap())
    };
    for (call, client, seconds) in [
        (Call::List, standard(), 60), // for comparison: the limits of the clients
        (Call::List, impatient(2), 0),
        (Call::Plays, standard(), 90),
        (Call::Plays, impatient(1), 90),
        (Call::Plays, impatient(2), 180),
        (Call::PlaysPage, standard(), 90),
        (Call::PlaysPage, impatient(2), 180),
        (Call::Report, standard(), 150),
        (Call::Report, impatient(2), 300),
        (Call::ReportFile, standard(), 150),
        (Call::ReportFile, impatient(2), 300),
    ] {
        let waited = patience(call, client).await.as_secs();
        assert!(
            (seconds..seconds + 25).contains(&waited), // a busy machine can add some
            "{call:?}: {waited} seconds instead of {seconds}"
        );
    }
}

#[tokio::test]
async fn events_are_the_same_as_for_other_calls() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let nobody = format!("http://{}", listener.local_addr().unwrap());
    drop(listener); // while it's open, a request would wait for an answer
    for call in [Call::List].into_iter().chain(NEW_CALLS) {
        let answer = call.answer().insert_header("x-request-id", "request-2");
        let (server, _) = serve(vec![ResponseTemplate::new(503), answer]).await;
        let events = Arc::new(Mutex::new(Vec::new()));
        for address in [&server.uri(), &nobody] {
            let events = Arc::clone(&events);
            let hook = move |e: &AudDEvent| {
                let shown = (e.method.clone(), e.url.clone(), e.request_id.clone());
                events.lock().unwrap().push((e.kind, e.http_status, shown));
            };
            let audd = client(address).on_event(Arc::new(hook)).build().unwrap();
            let done = tokio::time::timeout(Duration::from_secs(20), call.run(&audd)).await;
            let done = done.expect("an answer or a refusal at once");
            assert_eq!(done.is_ok(), address != &nobody);
        }
        let shown = |address: &str, request_id: Option<&str>| {
            let method = call.method().to_string();
            let url = format!("{address}/{method}/");
            (method, url, request_id.map(str::to_string))
        };
        let somebody = server.uri();
        let expected = [
            (EventKind::Request, None, shown(&somebody, None)),
            (
                EventKind::Response,
                Some(200),
                shown(&somebody, Some("request-2")),
            ),
            (EventKind::Request, None, shown(&nobody, None)),
            (EventKind::Exception, None, shown(&nobody, None)),
        ];
        assert_eq!(*events.lock().unwrap(), expected, "{call:?}");
    }
}

#[tokio::test]
async fn extra_parameters_are_sent_with_every_request() {
    let extra = HashMap::from(
        [
            ("new", "1"),
            ("radio_id", "9"),
            ("from_time", "1"),
            ("to_time", "2"),
            ("order", "x"),
            ("limit", "5"),
        ]
        .map(|(name, value)| (name.to_string(), value.to_string())),
    );
    let (server, audd) = serve(vec![
        page(&[], json!("one")),
        page(&[], json!(null)),
        page(&[], json!(null)),
    ])
    .await;
    let options = StreamPlaysOptions::default().extra_parameters(&extra);
    let plays = audd.streams().plays(options.clone().radio_ids([7]));
    assert!(read_all(plays.unwrap()).await.unwrap().is_empty());
    let page = audd.streams().plays_page(options, Some("abc")).await;
    assert!(page.unwrap().plays.is_empty());
    let asked_for_plays = asked(&server, "getStreamPlays").await;
    assert_eq!(
        asked_for_plays[0],
        fields([
            ("new", "1"),
            ("radio_id", "7"), // the typed ones win
            ("from_time", "1"),
            ("to_time", "2"),
            ("order", "asc"),
            ("limit", "100"),
        ])
    );
    assert_eq!(
        asked_for_plays[1],
        fields([("new", "1"), ("cursor", "one"), ("limit", "100")]),
        "the cursor stands for the streams, the times and the order"
    );
    assert_eq!(
        asked_for_plays[2],
        fields([
            ("new", "1"),
            ("radio_id", "9"),
            ("from_time", "1"),
            ("to_time", "2"),
            ("order", "x"),
            ("limit", "5"),
            ("cursor", "abc"),
        ])
    );

    let (server, audd) = serve(vec![success(json!({})), csv("attachment")]).await;
    let options = StreamReportOptions::new(START, START + DAY)
        .radio_ids([7])
        .extra_parameters(&extra);
    audd.streams().report(options.clone()).await.unwrap();
    let format = StreamReportFormat::Csv;
    audd.streams().report_file(options, format).await.unwrap();
    let mut expected = fields([
        ("new", "1"),
        ("radio_id", "7"),
        ("from_time", "1797724800"),
        ("to_time", "1797811200"),
        ("order", "x"),
        ("limit", "5"),
    ]);
    let asked_for_reports = asked(&server, "getStreamReport").await;
    assert_eq!(asked_for_reports[0], expected);
    expected.insert("format".into(), "csv".into());
    assert_eq!(asked_for_reports[1], expected);
}
