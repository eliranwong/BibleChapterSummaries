# Cleanup Report: `chapter_summary.data`

- **Database:** `chapter_summary.data`
- **Table:** `Summary` (`Book INTEGER`, `Chapter INTEGER`, `Content TEXT`)
- **Total rows:** 1,189
- **Rows modified:** **1,174**
- **Rows unchanged:** **15** (14 with legitimate trailing `---` sections such as `## **7. Scholarly and Theological Interpretations**` or `## **8. Connections to Other Biblical Passages**`, plus 1 `[NO_CONTENT]` row)

## What Was Removed
Trailing AI model closing offers appearing after the final horizontal rule (`---`) at the end of `Content`.

- **Single-section offers (1,173 rows):** The entire trailing section after `\n\s*---+\s*\n` (including the `---` separator itself) was removed when its first paragraph matched the English closing-offer pattern.
- **Multi-paragraph trailing section (1 row, `rowid=870`):** The trailing `---` section began with a legitimate `## **Conclusion**` paragraph followed by a blank line and an AI closing offer (`If you’d like, I can prepare a **verse-by-verse exegetical commentary**... Would you like me to do that next?`). Only the closing-offer paragraph was removed; `---` and `## **Conclusion**` were preserved.

> **Note:** Because the SQLite database was updated in-place without an archived pre-cleanup copy, individual per-row removed strings are not stored separately; the exact matching rule and observed examples are documented below.

## Detection Pattern Used
```regex
\b(if you['’]?d like|if you would like|if you wish|if you want|if you like|
   would you like|do you want|want me to|shall i|let me know|
   i can also|i can prepare|i can create|i can provide|i can produce|
   i can make|i can write|i can offer|
   feel free to|happy to help|would you prefer|which would you)\b
```
*(Case-insensitive, applied to paragraphs within trailing `---` sections shorter than 1,500 characters.)*

## Observed Examples of Removed Text
- `If you’d like, I can prepare a **verse-by-verse commentary** on <ref onclick="bcv(1,3,1)">Genesis 3</ref> next, so we can go even deeper into the Hebrew terms, literary devices, and theological nuances. Would you like me to do that?`
- `If you’d like, I can **create a visual chart mapping Cain’s and Seth’s genealogies** and their thematic differences — this would make the contrasts in <ref onclick="bcv(1,4,1)">Genesis 4</ref> even clearer. Would you like me to prepare that?`
- `If you’d like, I can also **map <ref onclick="bcv(1,13,1)">Genesis 13</ref>’s events onto a timeline of Abram’s life** to show how this chapter fits into the broader Genesis narrative. That would help visualize the covenant progression. Would you like me to do that?`
- `...Do you want me to proceed with that?`

## Post-Cleanup Verification
- `0` empty entries, `0` dangling `---` separators, `0` remaining AI closing offers.
- 1 row (`rowid=473`) ends with a legitimate rhetorical/theological question (`...how can he presume to judge the mysteries of divine justice?`).
