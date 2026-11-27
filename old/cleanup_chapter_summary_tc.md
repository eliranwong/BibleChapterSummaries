# Cleanup Report: `chapter_summary_tc.data`

- **Database:** `chapter_summary_tc.data`
- **Table:** `Summary` (`Book INTEGER`, `Chapter INTEGER`, `Content TEXT`)
- **Total rows:** 1,189
- **Rows modified:** **1,166** (1,138 ending in `？`/`?` + 28 ending with a follow-up sentence after `？`)
- **Rows unchanged:** **23** (legitimate trailing `---` summary/conclusion sections)

## What Was Removed
Trailing Traditional Chinese AI model closing offers appearing after the final horizontal rule (`\n\s*---+\s*\n`), along with the `---` separator itself.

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
- `如果你願意，我可以為你製作一份**<ref onclick="bcv(3,26,1)">利未記 26</ref>章的「祝福與咒詛對照表」**，讓你一眼看出順服與悖逆的結果，並附上新約的對應經文。  \n你要我幫你做這個表格嗎？這樣會更容易記憶與查考。`
- `如果你願意，我可以為你製作一份 **《約書亞記》1章的結構圖與神學主題對照表**，幫助你更直觀地掌握本章的重點。  \n你希望我為你製作嗎？這樣可以更清楚看到經文的邏輯與重點。`
- `✅ 如果你願意，我可以為你**繪製《列王紀上》第18章的結構圖與時間線**，讓你更直觀地看到事件的發展與神學重點。  \n你要我幫你做這個圖表嗎？這樣會更容易記住整章的脈絡。`

## Post-Cleanup Verification
- `0` empty entries, `0` dangling `---` separators, `0` remaining AI closing offers.
- 3 rows (`rowid=34, 772, 863`) end with legitimate theological reflection questions in `📜 **總結**` / `📌 **結論**` sections.
