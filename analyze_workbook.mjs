import { FileBlob, SpreadsheetFile } from "@oai/artifact-tool";

const path = "C:/Users/Selen/Downloads/Trading_Report_Mexc.xlsx";
const input = await FileBlob.load(path);
const workbook = await SpreadsheetFile.importXlsx(input);

const summary = await workbook.inspect({
  kind: "workbook,sheet,table,region",
  maxChars: 18000,
  tableMaxRows: 8,
  tableMaxCols: 16,
  tableMaxCellChars: 120,
});
console.log("SUMMARY\n" + summary.ndjson);

const sheets = await workbook.inspect({ kind: "sheet", include: "id,name" });
console.log("SHEETS\n" + sheets.ndjson);

for (const item of workbook.worksheets.items) {
  const used = item.getUsedRange();
  if (!used) continue;
  const address = used.address || used.getAddress?.() || "used";
  const inspect = await workbook.inspect({
    kind: "table",
    sheetId: item.name,
    range: address,
    include: "values,formulas",
    tableMaxRows: 300,
    tableMaxCols: 30,
    tableMaxCellChars: 200,
    maxChars: 50000,
  });
  console.log(`SHEET ${item.name} RANGE ${address}\n${inspect.ndjson}`);
}

const tradesSheet = workbook.worksheets.getItem("Trades");
const rows = tradesSheet.getRange("A2:L32").values
  .filter((r) => r[0] && typeof r[8] === "number");
const pnl = rows.map((r) => r[8]);
const winners = pnl.filter((x) => x > 0);
const losers = pnl.filter((x) => x < 0);
const zeros = pnl.filter((x) => x === 0);
const sum = (xs) => xs.reduce((a, b) => a + b, 0);
const bySide = (side) => rows.filter((r) => r[2] === side);
const chronological = [...rows].reverse();
let equity = 0;
let peak = 0;
let maxDrawdown = 0;
for (const row of chronological) {
  equity += row[8];
  peak = Math.max(peak, equity);
  maxDrawdown = Math.max(maxDrawdown, peak - equity);
}
const normal = rows.filter((r) => r[4] > 10);
console.log("STATS\n" + JSON.stringify({
  trades: rows.length,
  winners: winners.length,
  losers: losers.length,
  flat: zeros.length,
  winRateExcludingFlat: winners.length / (winners.length + losers.length),
  grossPnl: sum(pnl),
  winsPnl: sum(winners),
  lossesPnl: sum(losers),
  avgTrade: sum(pnl) / rows.length,
  maxWin: Math.max(...pnl),
  maxLoss: Math.min(...pnl),
  notionalMin: Math.min(...rows.map((r) => r[4])),
  notionalMax: Math.max(...rows.map((r) => r[4])),
  long: bySide("Long").length,
  short: bySide("Short").length,
  longPnl: sum(bySide("Long").map((r) => r[8])),
  shortPnl: sum(bySide("Short").map((r) => r[8])),
  totalNotional: sum(rows.map((r) => r[4])),
  avgNotionalNormal: sum(normal.map((r) => r[4])) / normal.length,
  maxDrawdownChronological: maxDrawdown,
  normalTrades: normal.length,
  firstCloseUtc: rows.at(-1)?.[11],
  lastCloseUtc: rows[0]?.[11],
}, null, 2));
