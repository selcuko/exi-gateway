//! Rule: a retained private input states no account identifier. The judge
//! reads every body of an `exi-private-capture/1` capture and every documented
//! private example in the corpora root's `private` directory, with the
//! identifier rule the private capture tool applies before it writes a body.

use exi_venues::venue::capture_privacy::contains_account_identifier;
use std::fs;
use std::path::{Path, PathBuf};

const PRIVATE_CAPTURE_SCHEMA: &str = "exi-private-capture/1";

fn files_under(directory: &Path, files: &mut Vec<PathBuf>) {
    let Ok(entries) = fs::read_dir(directory) else {
        return;
    };
    for entry in entries {
        let path = entry.expect("a corpus entry is readable").path();
        if path.is_dir() {
            files_under(&path, files);
        } else {
            files.push(path);
        }
    }
}

/// Every retained private body under `corpora`: documented examples under
/// `private/`, and the frames and responses of each private capture.
fn private_bodies(corpora: &Path) -> Vec<PathBuf> {
    let mut bodies = Vec::new();
    files_under(&corpora.join("private"), &mut bodies);
    bodies.retain(|path| path.file_name().is_some_and(|name| name != "manifest.toml"));
    for venue in fs::read_dir(corpora).expect("the corpora directory is readable") {
        let venue = venue.expect("a corpus entry is readable").path();
        let Ok(captures) = fs::read_dir(&venue) else {
            continue;
        };
        for capture in captures {
            let capture = capture.expect("a corpus entry is readable").path();
            let private = fs::read_to_string(capture.join("manifest.toml"))
                .ok()
                .and_then(|manifest| manifest.parse::<toml::Table>().ok())
                .is_some_and(|manifest| {
                    manifest.get("private_schema").and_then(toml::Value::as_str)
                        == Some(PRIVATE_CAPTURE_SCHEMA)
                });
            if private {
                files_under(&capture.join("frames"), &mut bodies);
                files_under(&capture.join("responses"), &mut bodies);
            }
        }
    }
    bodies
}

/// The retained private bodies that state an account identifier.
fn identifier_bodies(corpora: &Path) -> Vec<PathBuf> {
    private_bodies(corpora)
        .into_iter()
        .filter(|path| contains_account_identifier(&fs::read(path).expect("a body is readable")))
        .collect()
}

#[cfg(feature = "corpora")]
#[test]
fn retained_private_inputs_state_no_account_identifier() {
    let corpora = exi_test::corpora::root();
    assert!(
        !private_bodies(&corpora).is_empty(),
        "the corpora hold retained private inputs"
    );
    let found = identifier_bodies(&corpora);
    assert!(
        found.is_empty(),
        "retained private inputs state an account identifier: {found:?}"
    );
}

/// Control: a planted account UID is found in a capture's response and in a
/// documented example, and an empty identifier is not.
#[test]
fn a_planted_account_uid_is_refused() {
    let corpora = std::env::temp_dir().join(format!(
        "exi-suite-identifiers-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let capture = corpora.join("bybit/linear-private-20261118");
    let example = corpora.join("private/bybit-example-20261118");
    fs::create_dir_all(capture.join("responses")).unwrap();
    fs::create_dir_all(&example).unwrap();
    fs::write(
        capture.join("manifest.toml"),
        format!("private_schema = \"{PRIVATE_CAPTURE_SCHEMA}\"\n"),
    )
    .unwrap();
    let planted = capture.join("responses/0000.body");
    fs::write(&planted, r#"{"retCode":0,"result":{"userID":1234}}"#).unwrap();
    let documented = example.join("answer.body");
    fs::write(&documented, r#"{"result":{"list":[{"uid":"1234"}]}}"#).unwrap();
    fs::write(example.join("empty.body"), r#"{"result":{"uid":""}}"#).unwrap();
    fs::write(
        example.join("manifest.toml"),
        "uid = \"planted in a manifest\"\n",
    )
    .unwrap();

    let mut found = identifier_bodies(&corpora);
    found.sort();
    fs::remove_dir_all(&corpora).unwrap();
    let mut expected = vec![planted, documented];
    expected.sort();
    assert_eq!(found, expected);
}
