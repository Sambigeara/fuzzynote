//! A row shows its head without what ends it and is said elsewhere: in a place the path's labels,
//! from before the last note on the path and after it, and anywhere the brackets of its links.

use super::*;

/// What each row shows when the cursor is not on it, by its head.
fn shown<'a>(s: &'a Session, head: &str) -> Option<&'a str> {
    let row = s.rows.iter().find(|r| r.head == head).unwrap();
    row.shown.as_deref()
}

#[test]
fn a_row_in_a_place_hides_the_places_labels_at_the_end_of_its_head() {
    let mut s = session();
    put(&mut s, "oil", "Order oil #house", &[], 1_000);
    put(&mut s, "pump", "Pump #House", &[], 2_000);
    put(
        &mut s,
        "gutter",
        "clear the gutter #house, soon",
        &[],
        3_000,
    );
    put(
        &mut s,
        "plumber",
        "Call the plumber @joe #house",
        &[],
        4_000,
    );
    put(&mut s, "bins", "Bins out 2026-10-12 #house", &[], 5_000);
    put(&mut s, "middle", "the #house plan", &[], 6_000);

    go_to(&mut s, "#house");
    assert_eq!(shown(&s, "Order oil #house"), Some("Order oil"));
    assert_eq!(shown(&s, "Pump #House"), Some("Pump"), "in any case");
    assert_eq!(shown(&s, "clear the gutter #house, soon"), None);
    assert_eq!(shown(&s, "the #house plan"), None, "only at the end");
    // A label that is not the place's stops the taking off.
    assert_eq!(
        shown(&s, "Call the plumber @joe #house"),
        Some("Call the plumber @joe")
    );
    assert_eq!(
        shown(&s, "Bins out 2026-10-12 #house"),
        Some("Bins out 2026-10-12")
    );

    // Labels gone into one after another are taken off in any order, a day as it is written.
    go_to(&mut s, "@joe");
    assert_eq!(
        shown(&s, "Call the plumber @joe #house"),
        Some("Call the plumber")
    );
    s.act(Action::Back);
    clear(&mut s);
    go_to(&mut s, "2026-10-12");
    assert_eq!(shown(&s, "Bins out 2026-10-12 #house"), Some("Bins out"));
}

#[test]
fn the_box_stays_and_a_head_of_only_its_labels_shows_as_it_is() {
    let mut s = session();
    put(&mut s, "oil", "[ ] Order oil #house", &[], 1_000);
    put(&mut s, "boxed", "[ ] #house", &[], 2_000);
    put(&mut s, "bare", "#house", &[], 3_000);
    go_to(&mut s, "#house");
    assert_eq!(shown(&s, "[ ] Order oil #house"), Some("[ ] Order oil"));
    assert_eq!(shown(&s, "[ ] #house"), None);
    assert_eq!(shown(&s, "#house"), None);
}

#[test]
fn a_note_with_a_body_hides_the_places_labels_as_a_head_alone_does() {
    let mut s = session();
    put(
        &mut s,
        "oil",
        "Order oil #house\nfrom the depot",
        &[],
        1_000,
    );
    put(&mut s, "pump", "Pump #house\n#garden", &[], 2_000);
    put(&mut s, "boiler", "Boiler\n#house", &[], 3_000);
    go_to(&mut s, "#house");
    assert_eq!(shown(&s, "Order oil #house"), Some("Order oil"));
    assert_eq!(shown(&s, "Pump #house"), Some("Pump"));
    assert_eq!(shown(&s, "Boiler"), None, "its label is in the body");
    go_into(&mut s, "Order oil #house");
    assert_eq!(path(&s), ["#house", "Order oil"]);
}

#[test]
fn at_the_top_and_with_a_label_only_typed_nothing_is_hidden() {
    let mut s = session();
    put(&mut s, "oil", "Order oil #house", &[], 1_000);
    assert_eq!(shown(&s, "Order oil #house"), None);
    type_in(&mut s, "#house");
    assert_eq!(shown(&s, "Order oil #house"), None);
}

#[test]
fn every_label_on_the_path_is_hidden_from_a_row_its_arrow_and_the_path() {
    let mut s = session();
    put(&mut s, "boiler", "# Boiler #house", &[], 1_000);
    put(&mut s, "pump", "[ ] Pump #house", &["boiler"], 2_000);
    put(&mut s, "seal", "[ ] New seal #house", &["pump"], 3_000);
    go_to(&mut s, "#house");
    assert_eq!(shown(&s, "# Boiler #house"), Some("# Boiler"));
    go_into(&mut s, "# Boiler #house");
    // The heading mark goes too, as a rendered heading reads.
    assert_eq!(path(&s), ["#house", "Boiler"]);
    assert_eq!(shown(&s, "[ ] Pump #house"), Some("[ ] Pump"));
    let seal = s.rows.iter().find(|r| r.id == "seal").unwrap();
    assert_eq!(seal.shown.as_deref(), Some("[ ] New seal"));
    assert!(seal.links.is_empty(), "drawn under what it is under");
    type_in(&mut s, "seal");
    let seal = s.rows.iter().find(|r| r.id == "seal").unwrap();
    assert_eq!(seal.links, ["[ ] Pump"], "the arrow, its box kept");
    clear(&mut s);
    go_to(&mut s, "[ ]");
    go_into(&mut s, "[ ] Pump #house");
    assert_eq!(path(&s), ["#house", "Boiler", "[ ]", "[ ] Pump"]);
    assert_eq!(shown(&s, "[ ] New seal #house"), Some("[ ] New seal"));

    // Named from the line, a note is named on the path as its row reads in the place too.
    go_to(&mut s, "#house");
    assert_eq!(path(&s), ["#house"], "back to it");
    go_to(&mut s, "pump");
    assert_eq!(path(&s), ["#house", "[ ] Pump"]);

    // At the top nothing is on the path, and an arrow leaves off only what its row's own head
    // ends with, since the row says that. Words on the line list it flat, with its arrows.
    s.act(Action::Back);
    s.act(Action::Back);
    clear(&mut s);
    assert!(path(&s).is_empty());
    type_in(&mut s, "pump");
    let links = |s: &Session, id: &str| s.rows.iter().find(|r| r.id == id).unwrap().links.clone();
    assert_eq!(links(&s, "seal"), ["[ ] Pump"]);
    assert_eq!(links(&s, "pump"), ["# Boiler"]);
    put(&mut s, "seal", "[ ] New seal @joe", &["pump"], 3_000);
    assert_eq!(
        links(&s, "seal"),
        ["[ ] Pump #house"],
        "its row does not say #house"
    );
}

#[test]
fn a_head_named_without_its_labels_in_a_note_is_named_only_if_it_carries_the_paths_labels() {
    let mut s = session();
    put(&mut s, "boiler", "Boiler #house", &[], 1_000);
    put(&mut s, "oil", "Order oil #house", &["boiler"], 2_000);
    put(&mut s, "garden", "Order oil #garden", &["boiler"], 3_000);
    go_to(&mut s, "#house");
    go_to(&mut s, "boiler");
    assert_eq!(path(&s), ["#house", "Boiler"]);
    assert_eq!(shown(&s, "Order oil #house"), Some("Order oil"));
    assert_eq!(shown(&s, "Order oil #garden"), None);

    type_in(&mut s, "order oil");
    let named: Vec<&str> = s
        .rows
        .iter()
        .filter(|r| r.reasons.first().is_some_and(|r| r == "its name"))
        .map(|r| r.head.as_str())
        .collect();
    assert_eq!(named, ["Order oil #house"], "the row that reads so here");
    s.act(Action::GoIn);
    assert_eq!(path(&s), ["#house", "Boiler", "Order oil"]);
}

#[test]
fn the_row_under_the_cursor_shows_its_text_and_hiding_changes_nothing_else() {
    let mut s = session();
    put(&mut s, "boiler", "Boiler", &[], 1_000);
    put(&mut s, "oil", "Order oil #house", &["boiler"], 2_000);
    type_in(&mut s, "oil");
    let top = s.rows.iter().find(|r| r.id == "oil").unwrap().clone();
    clear(&mut s);
    go_to(&mut s, "#house");
    type_in(&mut s, "oil");
    let here = s.rows.iter().find(|r| r.id == "oil").unwrap().clone();
    assert_eq!(here.shown.as_deref(), Some("Order oil"));
    assert_eq!(
        (&here.head, &here.links, &here.reasons),
        (&top.head, &top.links, &top.reasons)
    );
    select(&mut s, "Order oil #house");
    assert_eq!(s.view().field.unwrap().text, "Order oil #house");
}

#[test]
fn a_head_is_named_without_the_labels_that_end_it() {
    let mut s = session();
    put(&mut s, "oil", "Order oil #house", &[], 1_000);
    put(&mut s, "other", "Order more oil", &[], 2_000);
    go_to(&mut s, "#house");
    // The row reads `Order oil`, and typing that names it, so going in goes where it reads.
    type_in(&mut s, "order oil");
    assert_eq!(heads(&s)[0], "Order oil #house");
    assert!(s.rows[0].reasons.iter().any(|r| r == "its name"));
    s.act(Action::GoIn);
    assert_eq!(path(&s), ["#house", "Order oil"]);

    // It is named with its labels too, and anywhere.
    s.act(Action::Back);
    s.act(Action::Back);
    clear(&mut s);
    type_in(&mut s, "order oil house");
    assert!(s.view().hints.iter().any(|h| h.action == Action::GoIn));
}

#[test]
fn a_head_typed_in_a_place_and_left_shows_without_the_label() {
    let mut s = session();
    put(&mut s, "oil", "Order oil #house", &[], 1_000);
    go_to(&mut s, "#house");
    s.act(Action::Write);
    edited(&mut s, "Bleed the radiators #house");
    s.act(Action::Move(1));
    let row = s.rows.iter().find(|r| r.head.starts_with("Bleed")).unwrap();
    assert_eq!(row.shown.as_deref(), Some("Bleed the radiators"));
}

#[test]
fn a_head_without_labels_is_named_before_one_that_only_ends_the_same_way() {
    let mut s = session();
    put(&mut s, "plain", "Order oil", &[], 1_000);
    put(&mut s, "garden", "Order oil #garden", &[], 2_000);
    type_in(&mut s, "order oil");
    s.act(Action::GoIn);
    assert_eq!(path(&s), ["Order oil"]);
}

#[test]
fn a_hub_is_named_before_the_dated_notes_that_share_its_name() {
    let mut s = session();
    put(&mut s, "hub", "Standup", &[], 1_000);
    put(&mut s, "d1", "Standup 2026-10-12", &[], 2_000);
    put(&mut s, "d2", "Standup 2026-10-13", &[], 3_000);
    type_in(&mut s, "standup");
    assert_eq!(heads(&s)[0], "Standup");
    let named = s
        .rows
        .iter()
        .filter(|r| r.reasons.iter().any(|r| r == "its name"));
    assert_eq!(named.count(), 1);
    s.act(Action::GoIn);
    assert_eq!(path(&s), ["Standup"]);
}

#[test]
fn in_a_place_a_name_without_labels_goes_into_the_note_whose_row_reads_so() {
    let mut s = session();
    put(&mut s, "house", "Order oil #house", &[], 1_000);
    put(&mut s, "garden", "Order oil #garden", &[], 2_000);
    go_to(&mut s, "#house");
    type_in(&mut s, "order oil");
    assert!(s.view().hints.iter().any(|h| h.action == Action::GoIn));
    s.act(Action::GoIn);
    assert_eq!(path(&s), ["#house", "Order oil"]);

    // At the top both read so, and neither is gone into.
    s.act(Action::Back);
    s.act(Action::Back);
    clear(&mut s);
    type_in(&mut s, "order oil");
    assert!(!s.view().hints.iter().any(|h| h.action == Action::GoIn));
}

#[test]
fn in_a_place_the_list_says_its_name_only_where_tab_goes() {
    let mut s = session();
    put(&mut s, "garden", "Order oil #garden", &[], 1_000);
    go_to(&mut s, "#house");
    type_in(&mut s, "order oil");
    assert!(
        !s.rows
            .iter()
            .any(|r| r.reasons.iter().any(|r| r == "its name"))
    );
    assert!(!s.view().hints.iter().any(|h| h.action == Action::GoIn));
    s.act(Action::GoIn);
    assert_eq!(path(&s), ["#house"]);

    // Once a note carries the path's labels, it is listed first as named, and gone into.
    put(&mut s, "house", "Order oil #house", &[], 2_000);
    clear(&mut s);
    type_in(&mut s, "order oil");
    assert_eq!(heads(&s)[0], "Order oil #house");
    assert!(named(&s, "Order oil #house"));
    s.act(Action::GoIn);
    assert_eq!(path(&s), ["#house", "Order oil"]);
}

#[test]
fn a_head_of_only_labels_and_a_heading_mark_shows_as_it_is() {
    let mut s = session();
    put(&mut s, "mark", "# #house", &[], 1_000);
    put(&mut s, "plans", "## Plans #house", &[], 2_000);
    go_to(&mut s, "#house");
    assert_eq!(shown(&s, "# #house"), None);
    assert_eq!(shown(&s, "## Plans #house"), Some("## Plans"));
    go_into(&mut s, "## Plans #house");
    assert_eq!(path(&s), ["#house", "Plans"]);
}

/// Whether the row with this head says it is named by the line.
fn named(s: &Session, head: &str) -> bool {
    let row = s.rows.iter().find(|r| r.head == head).unwrap();
    row.reasons.iter().any(|r| r == "its name")
}

#[test]
fn a_whole_head_archived_does_not_keep_the_name_from_a_note_that_can_be_seen() {
    let mut s = session();
    put(&mut s, "plain", "Order oil", &[], 1_000);
    select(&mut s, "Order oil");
    s.act(Action::Archive);
    put(&mut s, "house", "Order oil #house", &[], 2_000);
    s.act(Action::Select(None));
    type_in(&mut s, "order oil");
    // The list and going in agree: the note named is listed first, saying so, and gone into.
    assert_eq!(heads(&s)[0], "Order oil #house");
    assert!(named(&s, "Order oil #house"));
    s.act(Action::GoIn);
    assert_eq!(path(&s), ["Order oil #house"]);
}

#[test]
fn a_whole_head_that_does_not_hold_the_line_does_not_keep_the_name_either() {
    let mut s = session();
    put(&mut s, "plain", "Order oil", &[], 1_000);
    put(&mut s, "task", "[ ] Order oil #house", &[], 2_000);
    type_in(&mut s, "[ ] order oil");
    assert_eq!(heads(&s), ["[ ] Order oil #house"]);
    assert!(named(&s, "[ ] Order oil #house"));
    s.act(Action::GoIn);
    assert_eq!(path(&s), ["[ ] Order oil #house"]);
}

#[test]
fn a_row_hides_the_brackets_of_a_link_that_end_its_head_at_the_top_and_in_a_place() {
    let mut s = session();
    put(&mut s, "boiler", "Boiler", &[], 1_000);
    add(&mut s, "Call the plumber [[Boiler]]");
    s.act(Action::Select(None));
    assert_eq!(
        shown(&s, "Call the plumber [[Boiler]]"),
        Some("Call the plumber")
    );
    type_in(&mut s, "plumber");
    let plumber = s.rows.iter().find(|r| r.head.starts_with("Call")).unwrap();
    assert_eq!(plumber.shown.as_deref(), Some("Call the plumber"));
    assert_eq!(plumber.links, ["Boiler"], "the arrow says it");
    clear(&mut s);

    // In a place they come off with its labels, in either order.
    put(
        &mut s,
        "oil",
        "Order oil [[Boiler]] #house",
        &["boiler"],
        2_000,
    );
    put(
        &mut s,
        "flue",
        "Check the flue #house [[boiler]]",
        &["boiler"],
        3_000,
    );
    go_to(&mut s, "#house");
    assert_eq!(shown(&s, "Order oil [[Boiler]] #house"), Some("Order oil"));
    assert_eq!(
        shown(&s, "Check the flue #house [[boiler]]"),
        Some("Check the flue")
    );

    // Inside the note it links to, the tree says it.
    s.act(Action::Back);
    clear(&mut s);
    go_to(&mut s, "boiler");
    assert_eq!(
        shown(&s, "Call the plumber [[Boiler]]"),
        Some("Call the plumber")
    );
}

#[test]
fn brackets_that_name_no_linked_note_or_sit_mid_head_are_shown() {
    let mut s = session();
    put(&mut s, "boiler", "Boiler", &[], 1_000);
    put(&mut s, "nobody", "Ring [[Nobody]]", &["boiler"], 2_000);
    put(&mut s, "unlinked", "Ring about the [[Boiler]]", &[], 3_000);
    put(
        &mut s,
        "middle",
        "Ask about [[Boiler]] today",
        &["boiler"],
        4_000,
    );
    put(&mut s, "joined", "Ask about:[[Boiler]]", &["boiler"], 5_000);
    assert_eq!(shown(&s, "Ring [[Nobody]]"), None);
    assert_eq!(shown(&s, "Ring about the [[Boiler]]"), None);
    assert_eq!(shown(&s, "Ask about [[Boiler]] today"), None);
    assert_eq!(
        shown(&s, "Ask about:[[Boiler]]"),
        None,
        "only as a whole word"
    );
}

#[test]
fn brackets_naming_a_link_by_its_head_without_its_box_and_labels_are_hidden_too() {
    let mut s = session();
    put(
        &mut s,
        "bleed",
        "[ ] Bleed the radiators #house",
        &[],
        1_000,
    );
    put(
        &mut s,
        "key",
        "Buy a radiator key [[Bleed the radiators]]",
        &["bleed"],
        2_000,
    );
    assert_eq!(
        shown(&s, "Buy a radiator key [[Bleed the radiators]]"),
        Some("Buy a radiator key")
    );
}

#[test]
fn a_head_of_only_linked_brackets_shows_as_it_is() {
    let mut s = session();
    put(&mut s, "boiler", "Boiler", &[], 1_000);
    put(&mut s, "bare", "[[Boiler]]", &["boiler"], 2_000);
    put(&mut s, "boxed", "[ ] [[Boiler]]", &["boiler"], 3_000);
    put(&mut s, "mark", "# [[Boiler]]", &["boiler"], 4_000);
    put(
        &mut s,
        "drain",
        "[ ] Drain it [[Boiler]]",
        &["boiler"],
        5_000,
    );
    assert_eq!(shown(&s, "[[Boiler]]"), None);
    assert_eq!(shown(&s, "[ ] [[Boiler]]"), None);
    assert_eq!(shown(&s, "# [[Boiler]]"), None);
    assert_eq!(shown(&s, "[ ] Drain it [[Boiler]]"), Some("[ ] Drain it"));
}

#[test]
fn an_arrow_the_path_and_the_caret_read_a_note_without_its_linked_brackets() {
    let mut s = session();
    put(&mut s, "boiler", "Boiler", &[], 1_000);
    put(
        &mut s,
        "plumber",
        "Call the plumber [[Boiler]]",
        &["boiler"],
        2_000,
    );
    put(&mut s, "washer", "Buy a washer", &["plumber"], 3_000);
    type_in(&mut s, "washer");
    let washer = s.rows.iter().find(|r| r.id == "washer").unwrap();
    assert_eq!(washer.links, ["Call the plumber"]);

    clear(&mut s);
    s.take_caret();
    select(&mut s, "Call the plumber [[Boiler]]");
    assert_eq!(
        s.take_caret().head,
        Some("Call the plumber".len()),
        "what is typed next goes before them"
    );
    s.act(Action::GoIn);
    assert_eq!(path(&s), ["Call the plumber"]);
}

#[test]
fn brackets_that_stop_naming_their_link_show_again() {
    let mut s = session();
    put(&mut s, "boiler", "Boiler", &[], 1_000);
    put(
        &mut s,
        "plumber",
        "Call the plumber [[Boiler]]",
        &["boiler"],
        2_000,
    );
    type_in(&mut s, "plumber");
    assert_eq!(
        shown(&s, "Call the plumber [[Boiler]]"),
        Some("Call the plumber")
    );
    // Renamed elsewhere while the cursor holds the list still, the row is drawn again.
    select(&mut s, "Call the plumber [[Boiler]]");
    s.absorb([theirs("boiler", "Heater", 5_000)]);
    let plumber = s.rows.iter().find(|r| r.id == "plumber").unwrap();
    assert_eq!(plumber.shown, None);
    assert_eq!(plumber.links, ["Heater"]);

    // Named so again, they hide again.
    s.absorb([theirs("boiler", "Boiler", 6_000)]);
    let plumber = s.rows.iter().find(|r| r.id == "plumber").unwrap();
    assert_eq!(plumber.shown.as_deref(), Some("Call the plumber"));
    assert_eq!(plumber.links, ["Boiler"]);
}

#[test]
fn brackets_after_a_letter_of_more_than_one_byte_are_hidden_where_they_are() {
    let mut s = session();
    put(&mut s, "boiler", "Boiler", &[], 1_000);
    put(&mut s, "cafe", "Café [[Boiler]]", &["boiler"], 2_000);
    put(&mut s, "space", "Ring\u{a0}[[Boiler]]", &["boiler"], 3_000);
    assert_eq!(shown(&s, "Café [[Boiler]]"), Some("Café"));
    assert_eq!(shown(&s, "Ring\u{a0}[[Boiler]]"), Some("Ring"));
}

#[test]
fn hidden_brackets_are_those_whose_taking_out_drops_the_link_unless_the_text_names_it_again() {
    let mut s = session();
    put(&mut s, "boiler", "Boiler", &[], 1_000);
    add(&mut s, "Call the plumber [[Boiler]]");
    edited(&mut s, "Call the plumber");
    s.act(Action::Select(None));
    let id = s
        .rows
        .iter()
        .find(|r| r.head == "Call the plumber")
        .unwrap()
        .id
        .clone();
    assert!(
        s.notes.get(&id).unwrap().links.is_empty(),
        "taken out, the link goes"
    );

    // Named twice, the last pair is hidden, and taking out only that pair keeps the link.
    add(&mut s, "Ask [[Boiler]] now [[Boiler]]");
    s.act(Action::Select(None));
    assert_eq!(
        shown(&s, "Ask [[Boiler]] now [[Boiler]]"),
        Some("Ask [[Boiler]] now")
    );
    select(&mut s, "Ask [[Boiler]] now [[Boiler]]");
    edited(&mut s, "Ask [[Boiler]] now");
    s.act(Action::Select(None));
    let id = s
        .rows
        .iter()
        .find(|r| r.head == "Ask [[Boiler]] now")
        .unwrap()
        .id
        .clone();
    assert_eq!(s.notes.get(&id).unwrap().links, ["boiler"]);
}

#[test]
fn brackets_with_an_alias_or_a_section_or_in_code_are_shown() {
    let mut s = session();
    put(&mut s, "boiler", "Boiler", &[], 1_000);
    put(
        &mut s,
        "alias",
        "Call about [[Boiler|the boiler]]",
        &["boiler"],
        2_000,
    );
    put(
        &mut s,
        "section",
        "Order [[Boiler#parts]]",
        &["boiler"],
        3_000,
    );
    put(
        &mut s,
        "code",
        "Call the plumber `[[Boiler]]` #house",
        &["boiler"],
        4_000,
    );
    assert_eq!(shown(&s, "Call about [[Boiler|the boiler]]"), None);
    assert_eq!(shown(&s, "Order [[Boiler#parts]]"), None);
    go_to(&mut s, "#house");
    assert_eq!(
        shown(&s, "Call the plumber `[[Boiler]]` #house"),
        Some("Call the plumber `[[Boiler]]`")
    );
}

#[test]
fn an_arrow_leaves_off_the_labels_that_end_its_rows_head_on_either_side_of_its_brackets() {
    let mut s = session();
    put(&mut s, "boiler", "Boiler", &[], 1_000);
    put(
        &mut s,
        "bleed",
        "[ ] Bleed the radiators #house",
        &[],
        2_000,
    );
    put(
        &mut s,
        "before",
        "Buy a key #house [[Boiler]]",
        &["boiler", "bleed"],
        3_000,
    );
    put(
        &mut s,
        "after",
        "Buy a spanner [[Boiler]] #house",
        &["boiler", "bleed"],
        4_000,
    );
    type_in(&mut s, "buy");
    for id in ["before", "after"] {
        let row = s.rows.iter().find(|r| r.id == id).unwrap();
        assert_eq!(row.links, ["Boiler", "[ ] Bleed the radiators"], "{id}");
    }
}
