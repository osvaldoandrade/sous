# Sous wiki source

This directory is the local source for the Sous GitHub wiki. Page files are
markdown; navigation is driven by `_Sidebar.md`; the footer is `_Footer.md`.
The GitHub wiki at https://github.com/osvaldoandrade/sous/wiki is the
authoritative reader-facing surface; this directory is the writable source.

## Publishing

To publish changes from this directory to the GitHub wiki, run the publish
script from the repository root:

```bash
./wiki/publish.sh
```

The script clones the wiki repository into a temporary directory, syncs only
`.md` files from `wiki/` into it (deleting wiki files that are no longer
present locally), commits the result, and pushes to the wiki's `master`
branch. Markdown is the only file type published; HTML, CSS, and JavaScript
artifacts are not copied.

By default the script targets `osvaldoandrade/sous`. Pass an alternative
`owner/repo` as the first argument to publish to a fork or staging
repository:

```bash
./wiki/publish.sh myorg/sous-staging
```

## Writing a page

The wiki teaches. A reader who has never seen Sous should understand a page
on the first read and be able to act on it.

- **Say only what the code does.** Check commands, flags, settings, error
  codes, limits and defaults against the code, and run the steps of a guide
  before you publish it. `make test` checks links, `cs` commands and the
  identifiers a page names.
- **Address the reader as "you".** Present tense, active voice, one idea per
  sentence. Use the imperative for steps: "Run", "Create".
- **Use ordinary words:** "returns", "fails with", "permanently", "retries",
  "dead-letter queue", "asynchronous".
- **Open with what the page is for,** in two or three sentences. Then show
  the smallest working example before the full reference.
- **Tasks are numbered steps:** the action, the command, what the reader
  should see.
- **Reference is a table:** field or flag, type, default, meaning.
  Troubleshooting is a table too: symptom, cause, fix.
- **Say each thing once.** Link to the page that owns a topic instead of
  explaining it again.
- **Define a term where a page first uses it,** and use the same word after
  that. The [Glossary](Reference-Glossary.md) has them all.
- **One paragraph is one line of the file.** Paragraphs have at most four
  sentences.
- **Other pages link to headings.** Before you rename a heading, search the
  repository for its anchor.

## Page conventions

Page filenames map directly to wiki URL slugs. Cross-page links use the bare
page name without an extension, for example `[Developers-CLI](Developers-CLI)`.
`_Sidebar.md` controls the left-hand navigation and `_Footer.md` the page
footer; both are reserved filenames recognized by GitHub Wiki.

The set of canonical pages — including the Programming-Model, Developers,
Operators, and Reference families — is enumerated in the project plan and on
the wiki Home page.
