//! The session: the app itself, with no screen and no keyboard.
//!
//! There is one line and one list. The list shows the top of the space while the line is empty,
//! in the order its notes are kept in, and what the engine finds as it is typed, each with its
//! reasons. On the line words find and everything else holds (see `query`): a phrase, a tag, a
//! person, a day and a span narrow what is listed and never how it ranks, and a line of nothing
//! but those lists exactly what holds them, in the order the top of the space is in, or with a
//! span oldest first by the moment the span reads. A note is found by its own words and by the
//! head of a note it links to, so the name of a note brings what was written in it, as going
//! into the note does. The cursor is on the line or on a note of the list, and what is typed goes
//! where the cursor is. Archived notes stay out of every list until they are asked for.
//!
//! Going into a note makes it the place, and the path grows by one step. A place is a set and is
//! listed as the top of the space is: with nothing on the line, what is in it, which for a note is
//! everything under it however deep and what it links to, in the order the space keeps; with
//! something on the line, what that finds, the place's own notes first and then the rest of its
//! neighbourhood, each best first with its reasons. Where you are is what you are talking about,
//! so a note written there is linked to it. The line comes with you under one rule: if the note
//! contains what was typed, or holds what the line holds and its head and the heads of the notes
//! it links to have every word of it outside its phrases, that was a search, so the line clears,
//! and coming back puts it on an empty line again; otherwise it was a draft, and it stays on the
//! line to be written there.
//! Stepping back never throws away what is on the line; clearing it is asked for apart, and
//! offered as the way back while there is something on it. Going into a place already on the
//! path goes back to it, so the path never repeats, and a note on the path that is deleted, here
//! or elsewhere, steps out to just before it. Linking or unlinking a note of the list is a
//! correction. A `[[head]]` typed into a note is one more way of making a link: saving the note
//! links it to the note so headed. However it was made, a link is the target's id held on the
//! note.
//!
//! A tag, a person or a day is a place too, gone into from the line when the line is labels and
//! nothing else, each in turn, as a note is gone into from the line when the line is its name:
//! either way the line was a search for the place, so it clears and comes back on the way out, a
//! line of several labels a label at a time, each as if gone into alone. A span is not a place,
//! since a note written now could not be written in a span gone by. What is in a label is every
//! note carrying it, in the space's order, and typing finds among those first and then among what
//! the label's words find. A note written there ends its head with the label, as it would have
//! been typed, so that it reads as one written with the label on the line always has. A new row
//! opens with the label already in its head and the caret before it, so that what the writer sees
//! is what is written, and the note is in its place on every device from its first letter. Only a
//! note written there inherits, and it inherits the whole path. Since the path says its labels, a
//! row there that is not under the cursor shows its head without them where they end it, and the
//! path names a note as its row read where it was gone into from. A head is named without the
//! labels that end it too, so the words a row reads go into it.
//!
//! Labels gone into one after another are one place, so that going into today from inside a
//! tag is today's notes in that tag: what is in it is the notes carrying every one of them, and
//! a note written there ends its head with each it does not carry already, in the order of the
//! path. The place is the last note on the path, if there is one, together with the labels gone
//! into after it, so that `Boiler › today` is Boiler's notes from today and a note written there
//! links to Boiler and is of today. Where you are is the whole path, though, so a note written
//! there carries every label on it, those before the last note too, but for a box, which it
//! carries only where the box is the place: one written in `#house › Boiler overhaul › [ ]` is an
//! open task of the house under Boiler overhaul, and one written in that in turn is a note of the
//! house under the task, since what is written under a task is mostly about it, and is drawn under
//! it wherever it is drawn. Labels before the last note narrow nothing, so a note lists the same
//! however it was reached, but for the done tasks: a path through them lists what is done, so that
//! what was done under a done task is there to read beside what is written in it.
//!
//! A task is a note whose head starts with a box, `[ ]` while it is open and `[x]` once it is
//! done. Each box is a label too, of the open tasks or the done ones, gone into as a tag is, and a
//! note written there starts with it, since that is where a box is written. A new note headed by
//! a ticked box is a task done as it is written, wherever it is written. Asking for the done
//! tasks is asking for archived notes, since that is where they are, and a span with them
//! measures when they were done. Archiving a task ticks it and bringing it back unticks it, in
//! one version, so that no device sees the tick without the archiving, and that version says when
//! it was done. So while archived notes are shown the open box holds every task, done or not:
//! archiving is what took a task out of it, and showing what is archived puts that back.
//!
//! A date is plain text, written `2026-10-16`. A word such as `/fri` or `/tomorrow` is a quicker
//! way of typing one: the view says the date it stands for, on the line it holds the notes of
//! that day as the date written out does, and saving a note writes the date in its place.
//! `/task` is a quicker way of typing the open box in the same way: the line reads it as `[ ]`,
//! and saving a note takes it out of the head and starts the head with the box.
//!
//! The row the cursor is on is a field: its head is there to be typed into the moment the cursor
//! lands, and its body is opened for the rest. The face says what the note now reads as it is
//! typed, and every change to a head is written at once as a version, so that there is nothing
//! to press to keep a thing and the note is on every device as it is typed. Date words, and
//! `/task` as the box at the head's start, are written out when the cursor leaves the row, so that
//! a word on its way to being one is not made a date, and a head cleared to be typed again is not
//! written while it is empty. The body is written when it closes, since a version is the whole
//! note. The versions written in one visit of the cursor to a row are gathered into one entry, so
//! that undo takes back a visit and not a keystroke. A new note, opened at the top from an empty
//! line or under the row the cursor is on, is written at its first letter, and left with nothing in
//! it but the label it opened with, its row goes. The list holds still while the cursor walks it,
//! nothing put into it or moved in it, so that the arrow that leaves a head lands where it was
//! aimed, and is put in order when the cursor comes back to the line. But what changes shows at
//! once: a note that goes, deleted or ticked here or elsewhere, takes only its own row, so that
//! what was listed beside it, found by its name, does not go with it, and a note changed
//! elsewhere is drawn again where it stands.
//!
//! A list in the space's order, the one an empty line or a line of nothing but holds makes at the
//! top or in a place, draws each note under the note it is under, a level in: the first note it
//! links to that is listed, or failing one the nearest listed note above that, walked through what
//! is not listed. In a note's place a link to the note you are in is the top. What is under a note
//! follows it, the notes beside one another in the space's order, and a row's arrow leaves out
//! what the drawing says. A list of scores or of time stays flat with its arrows, since its order
//! is the point. The tree is drawn from the links and nothing of it is stored, so a note is
//! written as it is drawn: a row opened under a row with notes drawn under it is the first of
//! them, and one opened under any other is beside it, each linked to what it is drawn under.
//!
//! Where a note sits is kept, as it was in the original: a note opened under a row is placed where
//! it is drawn, after the note before it among those beside it or, first among them, before the
//! next, which in a flat list is after the row above; one opened or written from the line is at
//! the top, and it stays there on every device. An edit never moves a note; moving one is asked
//! for, a place at a time among the notes beside it, all under it going with it, and what was
//! placed after it stays where it was.
//!
//! A face owns none of this. It says what was asked for, as an [`Action`], carries out the
//! [`Effect`]s that come back, and paints the [`View`]. Which key or gesture asks for what is the
//! face's to decide, and so is editing the line: a terminal has to do that itself and a browser is
//! given it, so the session is told what the line now reads, and after typing where the caret is in
//! it, since what completes a tag, a person or a bracketed name being typed is offered only at the
//! end of the word, and what is offered is the app's to decide (see `offer`). Where the caret goes
//! when something other than typing changes what it is in is the session's, since it is the one
//! that changed it: it says where it put the caret, as a [`Caret`], and a face that worked that out
//! for itself would be working it out a second time. A face that is
//! reloaded under the person keeps where they were as the path's steps, and asks to be put back
//! there, so the engine gives the path as steps and takes it back as an action.

use serde::{Deserialize, Serialize};

use crate::engine::{Engine, Linked};
use crate::query::Query;
use crate::record::{Notes, Record};
use crate::score::Weights;
use crate::text;
use crate::time::{Day, Moment};

mod apply;
mod field;
mod list;
mod offer;
mod path;
mod undo;

pub use apply::Given;
use field::Writing;
pub use offer::Offer;
use path::Step;
use undo::Change;

const TOP_LIMIT: usize = 500;
const FOUND_LIMIT: usize = 60;
const PLACE_LIMIT: usize = 200;
/// How deep a row is drawn at most, the top being none: a note deeper is drawn this deep, and its
/// arrow says what it is under, since the drawing no longer does.
const DEEPEST: usize = 3;

/// What a session needs from the machine it runs on.
pub trait Host {
    /// The time, with this machine's offset from UTC.
    fn now(&self) -> Moment;

    /// An id for a new note: unique across devices, and sorting after the ids made before it.
    fn new_id(&self) -> String;

    /// Fills `buf` from the machine's source of randomness. For nonces and new writer ids.
    fn random(&self, buf: &mut [u8]);
}

/// Everything that can be asked of a session. One that does not apply where the cursor is does
/// nothing. As JSON an action is its name in snake case, with what it carries where it carries
/// something: `"write"`, `{"type":"a line"}`, `{"select":null}`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Action {
    /// The line now reads this. The cursor goes to the line.
    Type(String),
    /// Move the cursor down the list by this many notes, or up it. Up from the first note is
    /// the line.
    Move(i64),
    /// Put the cursor on this row of the list, or on the line.
    Select(Option<usize>),
    /// Move the note under the cursor this many places down among the notes beside it, those
    /// drawn under the same note or at the top, or up, with all that is drawn under it, and keep
    /// the cursor on it. Only where the list is in the order notes are kept in: with nothing on
    /// the line to rank by and no time on it, at the top or in a place.
    Shift(i64),
    /// Turn the line into a note, linked to the note being looked around, and put the cursor on
    /// it. With nothing on the line, open a new note at the top of the list to write in place.
    /// A line of labels and nothing else is never written: it is gone into as `GoIn` goes, and
    /// nothing happens where `GoIn` would go nowhere. On a row, write out its date words and open
    /// a new note under it to write in place, written as it is drawn in a list drawn as a tree:
    /// the first of the notes drawn under the row, if there are any, and otherwise beside it; or,
    /// if its head has a date word or `/task` still to write out, write those out and stay. On a
    /// new row left empty, the last under its note, take it out a level where it stands.
    Write,
    /// Go into the note under the cursor. On the line, go into what the line names: each tag,
    /// person or day of a line of nothing else, one after another, or else the one note it is the
    /// name of.
    GoIn,
    /// Step back out of the place being looked around, onto the line.
    Back,
    /// Open the body of the note under the cursor, so that the field holds the whole note. On
    /// the line, the note you are in, which is put under the cursor while its body is open.
    Open,
    /// The note under the cursor now reads this. The cursor stays on it. A head is written at
    /// once, as typed, unless it is empty; an open body is written when it closes.
    Edited(String),
    /// Write the note under the cursor as it is to be kept, with its date words written out,
    /// and close its body. The cursor stays: a note emptied is deleted, and a new note with
    /// nothing in it stays as an empty row, what was kept of it as it was typed taken back.
    Close,
    /// Write the note under the cursor as it stands, with its date words written out and its
    /// body, if it is open, kept as a version, and stay: the body stays open and the cursor
    /// where it is. What a face asks before it is hidden or reloaded, and vim's `:w`.
    Keep,
    /// Hand the note under the cursor to the face's editor, as it now reads, or on the line the
    /// note you are in. Comes back as [`Effect::Editor`], and what the editor leaves comes back
    /// as [`Action::Save`].
    Editor,
    /// The text of a note as the editor left it.
    Save {
        id: String,
        text: String,
    },
    /// Archive the note under the cursor, or bring it back. A task is ticked as it is archived
    /// and unticked as it is brought back.
    Archive,
    /// Delete the note under the cursor.
    Delete,
    /// Take away the note under the cursor if it has no text, and go up to the row above or
    /// onto the line: Backspace at the start of an empty row, which takes the row away as it
    /// would an empty line. A note with a body stays.
    Erase,
    /// Link the note under the cursor to the one being looked around, or take that link away,
    /// and with it all that is under the note. In labels with no note before them there is
    /// nothing to link to, and a note under the place through another note is unlinked there.
    Link,
    /// Copy the first URL in the note under the cursor, or its head.
    Copy,
    /// Open the first URL in the note under the cursor.
    OpenUrl,
    /// Go into the note this name in brackets names, `Boiler` for `[[Boiler]]`, leaving the note
    /// under the cursor as any step away does: a link in an open body followed.
    Follow(String),
    Undo,
    Redo,
    /// List archived notes too, or stop.
    ShowArchived,
    /// Say what each listed note scored, or stop.
    ShowScores,
    /// Go back to where a face kept you: these steps from the top, each gone into as it would be
    /// from the line, passing over a note that has gone, a label that is not one, and a place
    /// already on the path. The line clears, and the cursor is on it.
    Restore(Vec<KeptStep>),
    /// The caret is here, in characters, in what the cursor is in: the line, or the head of the
    /// note under the cursor. A face says it after typing, so that the tags or people the word it
    /// ends starts are offered, or the names what it ends in brackets starts, and when the caret
    /// moves while something is offered, which closes it unless the caret is still at the end of
    /// the word. A caret moved while nothing is offered changes nothing, so a face need not say it
    /// then.
    At(usize),
    /// Take a word offered, in place of the word the caret ends, with a space after it, or a name
    /// with its brackets closed: the one chosen, or the one at this place in what is offered.
    Take(Option<usize>),
    /// Choose the word offered this many after the one chosen, or before it, stopping at the
    /// first and the last.
    Choose(i64),
    /// Close what is offered, and do nothing else. It stays closed until the word is typed into.
    Dismiss,
}

/// A step of the path as a face keeps it across a reload: the note gone into, by its id, or the
/// label as it was typed, with the search the step was found with, if it was one. As JSON,
/// `{"note":"3f9a01c2-0001","search":"boi"}` or `{"label":"#house"}`. It is apart from the
/// path's own step, which holds what the session reads off the note and the label as well.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum KeptStep {
    Note {
        note: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        search: Option<String>,
    },
    Label {
        label: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        search: Option<String>,
    },
}

impl Action {
    /// Whether this action can change a note, and so needs the key verified. Typing into a
    /// head or opening a body begins a change, so it is refused with the writing of it: nothing
    /// is changed that could not then be written.
    pub fn writes(&self) -> bool {
        match self {
            Action::Write
            | Action::Open
            | Action::Edited(_)
            | Action::Editor
            | Action::Close
            | Action::Keep
            | Action::Save { .. }
            | Action::Archive
            | Action::Delete
            | Action::Erase
            | Action::Link
            | Action::Shift(_)
            | Action::Undo
            | Action::Redo
            | Action::Take(_) => true,
            Action::Type(_)
            | Action::Move(_)
            | Action::Select(_)
            | Action::GoIn
            | Action::Back
            | Action::Copy
            | Action::OpenUrl
            | Action::Follow(_)
            | Action::ShowArchived
            | Action::ShowScores
            | Action::Restore(_)
            | Action::At(_)
            | Action::Choose(_)
            | Action::Dismiss => false,
        }
    }
}

/// What a face has to do about an action. The session has already done its part.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Effect {
    /// A version of a note to keep, as one more line of this device's log.
    Keep(Record),
    /// A note to put in front of the person in the face's editor. What they make of it comes
    /// back as [`Action::Save`].
    Editor { id: String, text: String },
    /// Text for the clipboard.
    Copy(String),
    /// A URL to open.
    Open(String),
}

/// Where the session put the caret, in characters, when it and not the person's typing changed
/// what the caret is in: the line it changed, at the end, or after a word taken from what was
/// offered, wherever that was in the line or the head; a head the cursor landed on, one the
/// session changed under it, or one whose body opened or closed, at the end of the head, before
/// what its row hides from the end of it (see [`Row::shown`]) and the body is closed, or in a new
/// note with only its labels where they leave room. Typing never moves it, so where this says
/// nothing a face keeps its caret where it was, as far as the text still reaches. An open body's
/// caret is its editor's, so a body that stays open is not said.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
pub struct Caret {
    pub line: Option<usize>,
    /// In the head of the note under the cursor, or with its body just opened, in its text.
    pub head: Option<usize>,
}

impl Caret {
    /// This, with what was put after it put over it.
    pub fn then(&mut self, after: Caret) {
        self.line = after.line.or(self.line);
        self.head = after.head.or(self.head);
    }
}

/// What the caret is in, as an action or an arrival found it, so that what the session changed
/// can be told afterwards.
struct Spot {
    line: String,
    field: Option<Held>,
}

/// The note under the cursor, as far as the caret is concerned: which it is, its head, and
/// whether its body was open. A change under the head is not a change to what the caret is in.
struct Held {
    id: String,
    head: String,
    whole: bool,
}

/// Something that can be asked for where the cursor is, and what to call it there. A face puts
/// its own key or control beside the label.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Hint {
    pub action: Action,
    pub label: &'static str,
}

/// A note on the list.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct Row {
    pub id: String,
    pub head: String,
    /// The head as the row shows it when the cursor is not on it, where that differs from the
    /// head: a prefix of it, with what ends it and is said elsewhere taken off, the path's labels
    /// in a place and the brackets of the note's links. None when it reads as it is. In the
    /// terminal the row under the cursor shows its text as it is, whatever this says; the page's
    /// reads without what this leaves off until its caret goes into it.
    pub shown: Option<String>,
    /// Whether the note is a task, and if it is, whether its box is ticked. A task's head starts
    /// with its box, `[ ]` or `[x]`, so a face that draws the box takes the head's first three
    /// characters off, and the space after them that a box is written with.
    pub task: Option<bool>,
    pub archived: bool,
    /// Whether there is more to read than the head.
    pub has_body: bool,
    /// Whether the note is a fact of the place being looked around: under its note at any depth
    /// or linked from it, and carrying its labels. With nothing on the line a place lists only its
    /// facts; with something on it they come before what is only found there.
    pub linked: bool,
    /// The heads, as they are now and as a row here shows them, of the notes this one is linked
    /// to by id. The note being looked around is left out, since everything on the list is about
    /// it, and so is the note the row is drawn under, which the drawing says, so a row under the
    /// place through a note it is not drawn under says which.
    pub links: Vec<String>,
    /// Why the note is listed.
    pub reasons: Vec<String>,
    pub score: Option<f32>,
    /// How deep the row is drawn, under how many of the rows above it, from none to three. A list
    /// in the space's order draws each note under the listed note it is under; any other list is
    /// flat, and every row of it is at none.
    pub depth: usize,
    /// How deep the row is, however deep it is drawn.
    #[serde(skip)]
    pub(crate) level: usize,
    /// The listed note the row is drawn under, if any.
    #[serde(skip)]
    pub(crate) under: Option<String>,
    /// The notes not listed that the row is under the note it is drawn under through, outermost
    /// first: it stands among the rows beside it where they stand in the space's order. A row
    /// with any is not moved, and a new row beside it, or a move past it, is placed by the
    /// outermost.
    #[serde(skip)]
    pub(crate) through: Vec<String>,
    /// How the note is linked to the note you are in, on the empty line in its place, where the
    /// reasons say it in words. None anywhere else.
    #[serde(skip)]
    pub(crate) tie: Option<Linked>,
}

impl Row {
    /// The note the row stands at in the space's order among the rows beside it.
    pub(crate) fn stands(&self) -> &str {
        self.through.first().unwrap_or(&self.id)
    }
}

/// The note under the cursor as it now reads. There is one whenever the cursor is on a row.
#[derive(Debug, Serialize)]
pub struct Field<'a> {
    pub text: &'a str,
    /// Where the caret belongs, in characters, in a new note with nothing in it but the labels it
    /// opened with, whose row goes if the cursor leaves it so: after a task's box and before the
    /// labels at the end. Backspace there takes the row away. None for any other note.
    pub fresh: Option<usize>,
    /// The body is open: the text is to be shown and written whole, not only its head.
    pub whole: bool,
    /// When the note was written, as it is held: the day it belongs to, which a day label and a
    /// span read too. None for a new note not yet written, and for a note that never said.
    pub created: Option<Moment>,
}

/// The note being looked around, as a face shows what it says.
#[derive(Debug, Serialize)]
pub struct Here<'a> {
    pub id: &'a str,
    pub text: &'a str,
}

/// What to show.
#[derive(Debug, Serialize)]
pub struct View<'a> {
    /// Where you are, outermost first: the heads of the notes gone into, and the labels as they
    /// were typed, `#house`, `@joe` or `2026-10-16`.
    pub path: Vec<&'a str>,
    pub line: &'a str,
    /// What the date words and spans on the line stand for, in the order they were typed:
    /// `Fri 2026-10-16`, `Mon 2026-10-12 18:00 – now`. They are read for the day the line was
    /// last read on, as the list is.
    pub dates: &'a [String],
    /// The list: what is in the place on the path, or what the line finds there or at the top,
    /// or the top of the space when there is neither.
    pub rows: &'a [Row],
    /// Where what the line only finds in a place begins, after the place's facts that it
    /// matches: the row before which a face sets the two apart. None where nothing is set apart.
    pub finds_from: Option<usize>,
    /// The row the cursor is on. With none, it is on the line.
    pub cursor: Option<usize>,
    /// What just happened.
    pub status: &'a str,
    /// How many notes there are.
    pub notes: usize,
    /// What can be asked for where the cursor is. The way back is last.
    pub hints: &'a [Hint],
    pub archived_shown: bool,
    pub scores_shown: bool,
    /// The note being looked around, the last note on the path, so that a face can show what it
    /// says. None when there is no note on the path: labels alone have nothing to say.
    pub here: Option<Here<'a>>,
    /// The note under the cursor as it is being written, if the cursor is on a row.
    pub field: Option<Field<'a>>,
    /// The body to read is the note you are in, and not the field's: on the line in a note's
    /// place, and on a new row there until the cursor leaves it, typed into or not, while no body
    /// is written for it and its own is closed. A new row has nothing of its own to read until it
    /// is left, and a face cannot tell one from any other once a letter is typed, so the session
    /// says it, and writing a list in a note does not flash its body away at each first letter.
    /// What is read is not what the row opens: its body, opened or handed over, is its own.
    pub reads_here: bool,
    /// What is offered to complete the tag, person or bracketed name the caret ends, while it is
    /// offered.
    pub offer: Option<&'a Offer>,
}

/// One person at one space. Create one per face.
pub struct Session {
    host: Box<dyn Host>,
    device: String,
    engine: Engine,
    notes: Notes,
    line: String,
    rows: Vec<Row>,
    /// The row the cursor is on. With none, it is on the line.
    cursor: Option<usize>,
    show_archived: bool,
    show_scores: bool,
    status: String,
    /// The path, the last step gone into last.
    path: Vec<Step>,
    /// Changes to take back, newest last.
    undo: Vec<Change>,
    redo: Vec<Change>,
    /// The note under the cursor as it is being written. There is one if and only if the cursor
    /// is on a row, and it is for that row.
    field: Option<Writing>,
    /// The list has something to catch up on: a head written from a row, or versions arrived
    /// while the cursor was on the list. Put right when the cursor returns to the line, or when
    /// a chord rebuilds the list.
    stale: bool,
    /// The row under the cursor, whose note went from the list while it was being written in:
    /// it is not taken from under the hands, and goes once the cursor leaves it. The row put
    /// under the cursor for the note you are in, its body opened from the line, is held here too,
    /// so that it goes as the cursor leaves it and the list is as it was.
    going: Option<String>,
    /// What the last step out put back on the line, or nothing once anything else is typed there.
    /// A line that still reads so is as good as empty to the next step out.
    returned: String,
    /// What the action being carried out asks of the face.
    out: Vec<Effect>,
    /// Where the session has put the caret since a face last took it.
    caret: Caret,
    /// The line as it was read when the list was last made, which is whenever the line changes.
    parsed: Query,
    /// What the view says that is worked out from the rest, made once an action or an arrival
    /// is done with, so that a face may ask for the view as often as it likes: the dates the
    /// line stands for, what can be asked for, and how many notes there are.
    dates: Vec<String>,
    hints: Vec<Hint>,
    count: usize,
    /// The first row that only the line finds in a place, after a fact, by its note: held by
    /// id, so that a new row opened above it cannot move it.
    finds_from: Option<String>,
    /// The session held no notes when it opened and nothing has been asked of it yet, so what
    /// arrives is the space filling it, from as many logs as it has, and not news.
    filling: bool,
    /// What is offered to complete the tag, person or bracketed name the caret ends, while it is
    /// offered.
    offer: Option<Offer>,
    /// The last thing asked was typing, so that where the face says the caret is next is
    /// offered for.
    typed: bool,
}

impl Session {
    /// Opens a space. `device` names this device in the versions it writes, and breaks ties
    /// between versions written in the same millisecond.
    pub fn new(
        host: Box<dyn Host>,
        device: impl Into<String>,
        weights: Weights,
        notes: Notes,
    ) -> Self {
        let mut engine = Engine::with_weights(weights);
        for record in notes.records() {
            engine.upsert(record.note());
        }
        let filling = notes.is_empty();
        let mut session = Self {
            host,
            device: device.into(),
            engine,
            notes,
            line: String::new(),
            rows: Vec::new(),
            cursor: None,
            show_archived: false,
            show_scores: false,
            status: String::new(),
            path: Vec::new(),
            undo: Vec::new(),
            redo: Vec::new(),
            field: None,
            stale: false,
            going: None,
            returned: String::new(),
            out: Vec::new(),
            caret: Caret::default(),
            parsed: Query::default(),
            dates: Vec::new(),
            hints: Vec::new(),
            count: 0,
            finds_from: None,
            filling,
            offer: None,
            typed: false,
        };
        session.refresh(true);
        session.derive();
        session
    }

    /// Versions written from now on name this writer.
    pub fn writes_as(&mut self, device: impl Into<String>) {
        self.device = device.into();
    }

    /// The writer the versions this session writes name.
    pub fn device(&self) -> &str {
        &self.device
    }

    /// The images the notes held refer to, and a count that steps whenever that set changes.
    pub(crate) fn images(&self) -> (u64, impl Iterator<Item = &str>) {
        self.engine.images()
    }

    /// Whether Write would go in rather than write: the cursor is on a line of labels and
    /// nothing else, which is the name of a place and is gone into as Tab goes.
    pub(crate) fn write_goes_in(&self) -> bool {
        self.selected().is_none() && self.parsed.only_labels()
    }

    /// Whether the cursor is on the line, where a word taken changes only the line.
    pub(crate) fn on_line(&self) -> bool {
        self.field.is_none()
    }

    /// Does what was asked, and returns what the face has to do about it. Where it put the caret
    /// is taken apart, with [`Session::take_caret`].
    pub fn act(&mut self, action: Action) -> Vec<Effect> {
        self.filling = false;
        let typed = matches!(action, Action::Type(_) | Action::Edited(_));
        // What is offered lasts only while the face says where the caret is or chooses among it:
        // anything else asked for closes it, typing too, which offers again once the face says
        // where the caret has gone.
        let offer = self.offer.take();
        let after_typing = std::mem::replace(&mut self.typed, typed);
        let was = self.spot();
        let mut taken = None;
        match action {
            Action::At(at) => self.offer = self.offered_at(at, offer, after_typing),
            Action::Choose(by) => self.offer = offer.map(|offer| offer.chosen_by(by)),
            Action::Take(which) => taken = offer.and_then(|offer| self.take(offer, which)),
            Action::Dismiss => {}
            action => {
                // The note you are in, deleted here by whatever route, takes you out of it at
                // once, where any other note deleted leaves the list where it was. One deleted
                // elsewhere is not this action's doing, and waits for the cursor to come back to
                // the line, so that the row being walked or written in is not pulled away.
                let whole = self.gone_from().is_none();
                if let Some(action) = self.on_field(action) {
                    self.carry_out(action);
                }
                if whole && self.gone_from().is_some() {
                    self.refresh(true);
                }
            }
        }
        self.land();
        self.derive();
        // A word taken puts the caret after it, where it was taken, and not at the end.
        self.caret = match taken {
            Some(caret) => caret,
            None if typed => Caret::default(),
            None => self.placed(&was),
        };
        std::mem::take(&mut self.out)
    }

    /// Where the session has put the caret since this was last asked, for the face to put its
    /// own there. It is to be taken after every action and every arrival: an action says where the
    /// caret is now, so it replaces what was left untaken before it.
    pub fn take_caret(&mut self) -> Caret {
        std::mem::take(&mut self.caret)
    }

    fn spot(&self) -> Spot {
        Spot {
            line: self.line.clone(),
            field: self.field.as_ref().map(|field| Held {
                id: field.id.clone(),
                head: field.head().to_owned(),
                whole: field.whole,
            }),
        }
    }

    /// Where the caret goes, from what it was in before, as [`Caret`] says.
    fn placed(&self, was: &Spot) -> Caret {
        let head = self.field.as_ref().and_then(|field| {
            let moved = match &was.field {
                Some(held) if held.id == field.id => {
                    held.whole != field.whole || (!field.whole && held.head != field.head())
                }
                _ => true,
            };
            moved.then(|| self.home(field))
        });
        Caret {
            line: (self.line != was.line).then(|| self.line.chars().count()),
            head,
        }
    }

    /// Works out what the view says that follows from the rest. Called whenever an action or an
    /// arrival is done with, since nothing else changes what a session shows but its status.
    pub(super) fn derive(&mut self) {
        self.dates = self.parsed.shown();
        self.hints = self.hints();
        self.count = self.notes.len();
    }

    fn carry_out(&mut self, action: Action) {
        match action {
            Action::Type(line) => {
                if line != self.returned {
                    self.returned.clear();
                }
                self.line = line;
                self.refresh(true);
            }
            Action::Move(by) => self.step(by),
            Action::Select(None) => self.onto_line(),
            Action::Select(Some(row)) => {
                if row < self.rows.len() {
                    self.cursor = Some(row);
                }
            }
            Action::Write => self.write_line(),
            Action::GoIn => self.go_in(),
            Action::Back => self.back_to(self.path.len().saturating_sub(1)),
            // On the line the note to open, or to hand to the editor, is the note you are in, and
            // there is none to change, write or take away.
            Action::Open => self.open_here(),
            Action::Editor => self.edit_here(),
            Action::Edited(_) | Action::Close | Action::Keep | Action::Erase => {}
            Action::Save { id, text } => self.save(&id, &text),
            Action::Archive => self.archive(),
            Action::Delete => self.delete(),
            Action::Link => self.link(),
            Action::Shift(by) => self.shift(by),
            Action::Copy => self.copy(),
            Action::OpenUrl => self.open_url(),
            Action::Follow(name) => self.follow_link(&name),
            Action::Undo => self.undo(),
            Action::Redo => self.redo(),
            Action::ShowArchived => {
                self.show_archived = !self.show_archived;
                self.refresh(false);
            }
            Action::ShowScores => self.show_scores = !self.show_scores,
            Action::Restore(steps) => self.restore_path(steps),
            // What is offered is the act's, before anything else is done.
            Action::At(_) | Action::Take(_) | Action::Choose(_) | Action::Dismiss => {}
        }
    }

    /// Takes in versions written elsewhere: by other devices, or by other faces on this one.
    /// Says whether anything on show may have changed. A session's own versions, read back from
    /// where they were kept, are not news.
    pub fn absorb(&mut self, records: impl IntoIterator<Item = Record>) -> bool {
        let was = self.spot();
        let mut changed = Vec::new();
        for record in records {
            let id = record.id.clone();
            if self.notes.apply(record) {
                changed.push(id);
            }
        }
        changed.sort_unstable();
        changed.dedup();
        if changed.is_empty() {
            return false;
        }
        for id in &changed {
            match self.notes.get(id) {
                Some(record) => self.engine.upsert(record.note()),
                None => {
                    self.engine.remove(id);
                }
            }
        }
        // The list holds still while the cursor walks it, so that nothing is put in or moved
        // under it, and a note new from elsewhere is listed when the cursor comes back to the
        // line. What changed shows at once: a row whose note went is taken away where it stands,
        // and any other is drawn again. A version of the note under the cursor shows in its
        // field, if its head has not been changed here.
        if self.cursor.is_some() {
            self.stale = true;
            for id in &changed {
                self.redraw_arrows(id);
            }
            self.follow(&changed);
            self.land();
        } else {
            self.refresh(false);
        }
        // What fills a session that held nothing is the space arriving, not a change to it.
        if !self.filling {
            self.status = format!("{} changed elsewhere", changed.len());
        }
        // What is offered was for the text as it was typed: a change to it from elsewhere, or
        // the cursor taken off it, closes it.
        let placed = self.placed(&was);
        let on = |field: Option<&str>| field == self.field.as_ref().map(|f| f.id.as_str());
        if placed != Caret::default() || !on(was.field.as_ref().map(|held| held.id.as_str())) {
            self.offer = None;
        }
        self.derive();
        self.caret.then(placed);
        true
    }

    /// Puts a message where the session puts its own, for what only the face can know: that an
    /// effect could not be carried out, say.
    pub fn say(&mut self, status: impl Into<String>) {
        self.status = status.into();
    }

    /// The note under the cursor as it reads now, open or not, and when it last changed: when it
    /// was last written, if it still reads so, and otherwise now, its change not yet written.
    pub fn writing(&self) -> Option<(&str, Moment)> {
        let field = self.field.as_ref()?;
        let kept = self.notes.get(&field.id).filter(|r| r.text == field.text);
        let changed = kept.and_then(|r| r.updated.or(r.stamp).or(r.created));
        Some((&field.text, changed.unwrap_or_else(|| self.host.now())))
    }

    /// Where you are, as a face keeps it across a reload: each step of the path, outermost
    /// first, to give back as [`Action::Restore`].
    pub fn steps(&self) -> Vec<KeptStep> {
        self.path.iter().map(Step::kept).collect()
    }

    pub fn view(&self) -> View<'_> {
        // What is held for the view is made again whenever anything it follows from changes.
        debug_assert_eq!(self.hints, self.hints(), "hints made after the last change");
        debug_assert_eq!(
            self.count,
            self.notes.len(),
            "notes counted after the last change"
        );
        debug_assert_eq!(
            self.dates,
            Query::read(&self.line, self.today()).shown(),
            "the line read after it last changed"
        );
        View {
            path: self.path.iter().map(Step::name).collect(),
            line: &self.line,
            dates: &self.dates,
            rows: &self.rows,
            finds_from: self
                .finds_from
                .as_ref()
                .and_then(|id| self.rows.iter().position(|r| &r.id == id)),
            cursor: self.cursor,
            status: &self.status,
            notes: self.count,
            hints: &self.hints,
            archived_shown: self.show_archived,
            scores_shown: self.show_scores,
            here: self
                .place_note()
                .and_then(|id| self.notes.get(id))
                .map(|record| Here {
                    id: &record.id,
                    text: &record.text,
                }),
            field: self.field.as_ref().map(|field| Field {
                text: &field.text,
                fresh: field.blank().then(|| field.start()),
                whole: field.whole,
                created: self.notes.get(&field.id).and_then(|r| r.created),
            }),
            reads_here: self.reads_here(),
            offer: self.offer.as_ref(),
        }
    }

    /// Whether the body to read is the note you are in, as [`View::reads_here`] says.
    fn reads_here(&self) -> bool {
        let here = self
            .place_note()
            .is_some_and(|id| self.notes.get(id).is_some());
        here && self.field.as_ref().is_none_or(|field| {
            let body = field.text.split_once('\n').map_or("", |(_, body)| body);
            field.new && !field.whole && body.trim().is_empty()
        })
    }

    /// Today, by the host's clock.
    fn today(&self) -> Day {
        self.host.now().day()
    }

    /// What can be asked for where the cursor is. The way back is always last.
    fn hints(&self) -> Vec<Hint> {
        // While a word is offered for, only what is about the offer applies, and closing it is
        // the way back.
        if self.offer.is_some() {
            return vec![
                Hint {
                    action: Action::Take(None),
                    label: "take",
                },
                Hint {
                    action: Action::Choose(1),
                    label: "choose",
                },
                Hint {
                    action: Action::Dismiss,
                    label: "close",
                },
            ];
        }
        let zoomed = !self.path.is_empty();
        let mut hints = Vec::new();
        let mut offer = |action, label| hints.push(Hint { action, label });
        let field = self.field.as_ref();
        let changed = field.is_some_and(Writing::differs);
        let blank = field.is_some_and(Writing::empty);
        // An open body offers only what is about the note, and closing it is the way back.
        if field.is_some_and(|f| f.whole) {
            if changed {
                offer(Action::Undo, "put back");
            }
            if !blank {
                offer(Action::Delete, "delete");
            }
            offer(Action::Close, "done");
            return hints;
        }
        match (self.selected(), field) {
            (Some(row), Some(field)) => {
                // A new note with nothing in it is already an empty row to write in, and the last
                // under its note goes out a level. A head with a word still to write out writes
                // it out first.
                if blank {
                    if self.steps_out().is_some() {
                        offer(Action::Write, "out a level");
                    }
                } else {
                    offer(
                        Action::Write,
                        match (field.has_words(self.today()), zoomed) {
                            (true, _) => "write out",
                            (false, true) => "new note here",
                            (false, false) => "new note",
                        },
                    );
                }
                offer(Action::Open, "body");
                offer(Action::Editor, "editor");
                // A new note with nothing in it has nowhere to go in to and nothing to act on.
                if !blank {
                    offer(Action::GoIn, "go in");
                    // Labels alone have nothing to link to: what is written there carries them.
                    // Nor has the place's own note, listed when the line names it. A row under
                    // the place through another note is in it already, and is unlinked there.
                    if let Some(around) = self.place_note().filter(|&around| *around != row.id) {
                        let holds = |from: &String, to: &String| {
                            self.notes.get(from).is_some_and(|n| n.links.contains(to))
                        };
                        let linked = holds(&row.id, around) || holds(around, &row.id);
                        if linked || self.under_through(&row.id).is_none() {
                            offer(Action::Link, if linked { "unlink" } else { "link" });
                        }
                    }
                    // A task is ticked by archiving it, and says so.
                    offer(
                        Action::Archive,
                        match (text::task(&field.text).is_some(), row.archived) {
                            (true, false) => "tick",
                            (true, true) => "untick",
                            (false, false) => "archive",
                            (false, true) => "unarchive",
                        },
                    );
                    offer(Action::Delete, "delete");
                    offer(Action::Copy, "copy");
                    // Only the one note under the cursor is read for a URL, once per view.
                    if !text::facts(&field.text).urls.is_empty() {
                        offer(Action::OpenUrl, "open URL");
                    }
                    // A move goes among the notes beside the row, so only where there is one.
                    if let Some(i) = self.cursor {
                        if self.sibling(i, -1).is_some() {
                            offer(Action::Shift(-1), "move up");
                        }
                        if self.sibling(i, 1).is_some() {
                            offer(Action::Shift(1), "move down");
                        }
                    }
                }
            }
            _ => {
                let label = match (self.line.trim().is_empty(), zoomed) {
                    (true, false) => "new note",
                    (true, true) => "new note here",
                    (false, false) => "write",
                    (false, true) => "write here",
                };
                // A line of labels alone is gone into by Write, so only going in is offered.
                if !self.write_goes_in() {
                    offer(Action::Write, label);
                }
                if !self.places_named().is_empty() {
                    offer(Action::GoIn, "go in");
                }
                // The note you are in is opened from the line, as a row's note is from its row.
                if self.place_note().is_some() {
                    offer(Action::Open, "body");
                    offer(Action::Editor, "editor");
                }
                if !self.rows.is_empty() {
                    offer(Action::Move(1), "pick a note");
                }
                offer(
                    Action::ShowArchived,
                    if self.show_archived {
                        "hide archived"
                    } else {
                        "show archived"
                    },
                );
            }
        }
        // Undo puts back a head changed in this visit, and otherwise takes back the last change,
        // and says which it will be. Redo is not offered over a change, since the change cleared
        // what there was to redo. A new note is the change, so only putting it back is offered
        // there.
        if changed {
            offer(Action::Undo, "put back");
        } else if !blank && !self.undo.is_empty() {
            offer(Action::Undo, "undo");
        }
        if !changed && !blank && !self.redo.is_empty() {
            offer(Action::Redo, "redo");
        }
        // Off the row, then off the text, then out of the place.
        match self.cursor {
            Some(_) => offer(Action::Select(None), "up"),
            None if !self.line.is_empty() => offer(Action::Type(String::new()), "clear"),
            None if zoomed => offer(Action::Back, "back"),
            None => {}
        }
        hints
    }

    /// Asks for the first URL of the note under the cursor, or its head, to be copied.
    fn copy(&mut self) {
        let Some(record) = self.selected_record() else {
            return;
        };
        let (what, payload) = match text::facts(&record.text).urls.first() {
            Some(url) => ("URL", url.clone()),
            None => ("head", record.head().to_owned()),
        };
        self.status = format!("copied {what}: {}", text::fit(&payload, 50));
        self.out.push(Effect::Copy(payload));
    }

    fn open_url(&mut self) {
        let Some(record) = self.selected_record() else {
            return;
        };
        let Some(url) = text::facts(&record.text).urls.first().cloned() else {
            self.status = "no URL in that note".into();
            return;
        };
        self.status = format!("opened {}", text::fit(&url, 60));
        self.out.push(Effect::Open(url));
    }
}

#[cfg(test)]
mod tests;
