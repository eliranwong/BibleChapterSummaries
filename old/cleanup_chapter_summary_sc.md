# Cleanup Report: `chapter_summary_sc.data`

- **Database:** `chapter_summary_sc.data`
- **Table:** `Summary` (`Book INTEGER`, `Chapter INTEGER`, `Content TEXT`)
- **Total rows:** 1,189
- **Rows modified:** **1,166** (1,138 ending in `？`/`?` + 28 ending with a follow-up sentence after `？`)
- **Rows unchanged:** **23** (legitimate trailing `---` summary/conclusion sections)

## What Was Removed
Trailing Simplified Chinese AI model closing offers appearing after the final horizontal rule (`\n\s*---+\s*\n`), along with the `---` separator itself.

> **Note:** Because the SQLite database was updated in-place without an archived pre-cleanup copy, individual per-row removed strings are not stored separately; the exact matching rule and observed examples are documented below.

## Detection Pattern Used
```regex
(如果你愿意|如果您愿意|如果你願意|如果您願意|如果你想|如果您想|如果你需要|如果您需要|
 如果愿意|如果願意|若你需要|若您需要|若你愿意|若你願意|若您愿意|若您願意|
 你要我|你需要我|您要我|您需要我|是否需要|要不要我|要我为你|要我為您|要我為你|要我为您|
 我可以为你|我可以为您|我可以為你|我可以為您|我可以为|我可以為|我也可以|
 我可以在下一步|下一步我可以|接下来我可以|接下來我可以|
 需要我为你|需要我为您|需要我為你|需要我為您|想让我|想讓我|希望我|请问|請問|告诉我|告訴我)
```
*(Applied to paragraphs within trailing `---` sections shorter than 1,500 characters.)*

## Observed Examples of Removed Text
- `如果你愿意，我可以为你制作一份**<ref onclick="bcv(3,26,1)">利未记 26</ref>章的「祝福与咒诅对照表」**，让你一眼看出顺服与悖逆的结果，并附上新约的对应经文。  \n你要我帮你做这个表格吗？这样会更容易记忆与查考。`
- `如果你愿意，我可以为你制作一份 **《约书亚记》1章的结构图与神学主题对照表**，帮助你更直观地掌握本章的重点。  \n你希望我为你制作吗？这样可以更清楚看到经文的逻辑与重点。`
- `✅ 如果你愿意，我可以为你**绘制《列王纪上》第18章的结构图与时间线**，让你更直观地看到事件的发展与神学重点。  \n你要我帮你做这个图表吗？这样会更容易记住整章的脉络。`

## Post-Cleanup Verification
- `0` empty entries, `0` dangling `---` separators, `0` remaining AI closing offers.
- 3 rows (`rowid=34, 772, 863`) end with legitimate theological reflection questions in `📜 **总结**` / `📌 **结论**` sections.
