// The query console: an editor with syntax colors that sends its SQL to the coordinator and
// shows the result and plan, the tables it can query, the workers' health, example queries,
// and a history of the queries run from this browser.

const editor = document.getElementById("sql");
const editorHighlight = document.getElementById("sql-highlight");
const editorLines = document.getElementById("sql-lines");
const runButton = document.getElementById("run");
const runLabel = document.getElementById("run-label");
const explainButton = document.getElementById("explain");
const shortcutsButton = document.getElementById("shortcuts-button");
const shortcutsDialog = document.getElementById("shortcuts");
const statusLine = document.getElementById("status");
const results = document.getElementById("results");
const resultsNote = document.getElementById("results-note");
const resultViews = document.getElementById("result-views");
const schemaList = document.getElementById("schema-list");
const schemaNote = document.getElementById("schema-note");
const schemaFilter = document.getElementById("schema-filter");
const workerList = document.getElementById("worker-list");
const clusterNote = document.getElementById("cluster-note");
const examplesButton = document.getElementById("examples-button");
const examplesMenu = document.getElementById("examples-menu");
const historyList = document.getElementById("history-list");
const historyNote = document.getElementById("history-note");
const historyClear = document.getElementById("history-clear");
const telemetry = document.getElementById("telemetry");
const headerLive = document.getElementById("header-live");
const headerLiveText = document.getElementById("header-live-text");
const reducedMotion = window.matchMedia("(prefers-reduced-motion: reduce)");

const isMac = /mac|iphone|ipad/i.test(navigator.userAgentData?.platform ?? navigator.platform);
document.getElementById("shortcut").textContent = isMac ? "⌘ Enter" : "Ctrl Enter";
for (const key of document.querySelectorAll(".mod")) {
    key.textContent = isMac ? "⌘" : "Ctrl";
}

// Columns of these SQL types are numbers, aligned to the right.
const NUMERIC_TYPES = new Set(["BIGINT", "DOUBLE"]);

// A successful answer can be shown in several views. The one picked last for each kind of
// answer is kept for the next answer of that kind.
const VIEWS = { rows: ["rows", "optimizer", "stages", "text"], explain: ["optimizer", "stages", "text"] };
const VIEW_LABELS = { rows: "Rows", optimizer: "Optimizer", stages: "Stages", text: "Text" };
const chosenView = { rows: "rows", explain: "stages" };
let shown = null; // The answer on screen, or null for a message.
let workerOrder = []; // Worker URLs in the coordinator's order; each keeps one color.

function plural(n, word) {
    return `${n.toLocaleString()} ${word}${n === 1 ? "" : "s"}`;
}

function milliseconds(ms) {
    return ms < 10 ? `${ms.toFixed(1)} ms` : `${Math.round(ms).toLocaleString()} ms`;
}

function showStatus(kind, text) {
    statusLine.className = `status status-${kind}`;
    statusLine.textContent = text;
}

// Creates an element with an optional class and text. Text is never parsed as HTML.
function element(tag, className, text) {
    const node = document.createElement(tag);
    if (className) {
        node.className = className;
    }
    if (text !== undefined) {
        node.textContent = text;
    }
    return node;
}

function showMessage(text, className = "results-message") {
    shown = null;
    resultViews.hidden = true;
    telemetry.hidden = true;
    resultsNote.textContent = "";
    results.replaceChildren(element("p", className, text));
}

// DOUBLE results carry float noise such as 127132372.65120004, so they are shown rounded:
// 1 to 4 decimals, or 4 significant digits below 1. The tooltip has the exact value.
const roundedLarge = new Intl.NumberFormat("en-US", { minimumFractionDigits: 1, maximumFractionDigits: 4, useGrouping: false });
const roundedSmall = new Intl.NumberFormat("en-US", { maximumSignificantDigits: 4, useGrouping: false });

function roundDouble(text) {
    const n = Number(text);
    if (!Number.isFinite(n)) {
        return text;
    }
    return (Math.abs(n) >= 1 || n === 0 ? roundedLarge : roundedSmall).format(n);
}

function showTable(reply) {
    const numeric = reply.types.map((type) => NUMERIC_TYPES.has(type));
    const double = reply.types.map((type) => type === "DOUBLE");
    const table = element("table", "results-table");

    const headRow = element("tr");
    headRow.append(element("th", "row-number", "#"));
    reply.columns.forEach((name, i) => {
        const th = element("th", numeric[i] ? "num" : "");
        th.append(element("span", "column-name", name), element("span", "column-type", reply.types[i]));
        headRow.append(th);
    });
    const head = element("thead");
    head.append(headRow);
    table.append(head);

    const body = element("tbody");
    reply.rows.forEach((row, r) => {
        const tr = element("tr");
        tr.append(element("td", "row-number", String(r + 1)));
        row.forEach((value, i) => {
            const td = element("td", numeric[i] ? "num" : "");
            if (value === null) {
                td.append(element("span", "null", "NULL"));
            } else if (double[i]) {
                td.textContent = roundDouble(value);
                if (td.textContent !== value) {
                    td.title = value;
                }
            } else {
                td.textContent = value;
            }
            tr.append(td);
        });
        body.append(tr);
    });
    table.append(body);

    results.replaceChildren(table);
    if (reply.row_count === 0) {
        results.append(element("p", "results-message", "The query returned no rows."));
    }
    resultsNote.textContent =
        reply.rows.length < reply.row_count
            ? `Showing the first ${reply.rows.length.toLocaleString()} of ${plural(reply.row_count, "row")}`
            : `${plural(reply.row_count, "row")} · ${plural(reply.columns.length, "column")}`;
}

// Operators get a color by what they do.
function operatorKind(name) {
    if (name === "Scan") return "scan";
    if (name === "HashJoin" || name === "Join") return "join";
    if (name === "HashAggregate" || name === "Aggregate") return "aggregate";
    if (["Sort", "TopN", "Limit"].includes(name)) return "order";
    return "other";
}

function planNodeCard(name, details, kind, tag = "div") {
    const card = element(tag, `plan-node kind-${kind}`);
    card.append(element("span", "plan-node-name", name));
    for (const detail of details) {
        const line = element("span", "plan-node-detail", detail);
        line.title = detail;
        card.append(line);
    }
    return card;
}

function childList(...items) {
    const list = element("ul", "plan-children");
    list.append(...items);
    return list;
}

// Scrolls a stage into view and flashes it.
function jumpToStage(id) {
    const box = document.getElementById(`plan-stage-${id}`);
    box.scrollIntoView({ behavior: "smooth", block: "nearest" });
    box.classList.remove("is-target");
    void box.offsetWidth; // Restart the flash if it is still running.
    box.classList.add("is-target");
}

// One operator and everything below it. A StageInput is drawn as the Exchange that brings
// in an earlier stage's rows; clicking it jumps to that stage.
function planItem(node, stages) {
    const item = element("li");
    if (node.stage !== undefined) {
        const source = stages.get(node.stage);
        const card = planNodeCard("Exchange", [source.output, `from Stage ${source.id}`], "exchange", "button");
        card.type = "button";
        card.title = `Show Stage ${source.id}`;
        card.addEventListener("click", () => jumpToStage(source.id));
        item.append(card);
        return item;
    }
    item.append(planNodeCard(node.name, node.details, operatorKind(node.name)));
    if (node.children.length > 0) {
        item.append(childList(...node.children.map((child) => planItem(child, stages))));
    }
    return item;
}

// The stage that reads each stage's output.
function stageReaders(stages) {
    const readers = new Map();
    const visit = (node, reader) => {
        if (node.stage !== undefined) {
            readers.set(node.stage, reader);
        }
        node.children.forEach((child) => visit(child, reader));
    };
    stages.forEach((stage) => visit(stage.plan, stage.id));
    return readers;
}

// "http://127.0.0.1:7001" → "127.0.0.1:7001".
function workerName(url) {
    return url.replace(/^https?:\/\//, "");
}

// A chip for one task that ran: a dot in its worker's color, the worker, and its rows.
function taskChip(task, workerIndex) {
    const chip = element("span", "task-chip");
    chip.style.setProperty("--worker-color", `var(--worker-${workerIndex % 6})`);
    const where = task.partition === null ? "" : ` · partition ${task.partition}`;
    chip.title = `${workerName(task.worker)}${where}: ${plural(task.rows, "row")}`;
    chip.append(element("span", "task-worker", workerName(task.worker)), plural(task.rows, "row"));
    return chip;
}

function stageBox(stage, stages, readers, workers) {
    const box = element("section", "plan-stage");
    box.id = `plan-stage-${stage.id}`;
    const head = element("div", "plan-stage-head");
    const label = element("span", "plan-stage-label");
    label.append(element("strong", "", `Stage ${stage.id}`), ` · ${stage.tasks}`);
    const ran = stage.ran ?? [];
    const rows = ran.length > 0 ? plural(ran.reduce((sum, task) => sum + task.rows, 0), "row") : "rows";
    const output = readers.has(stage.id)
        ? `sends ${rows} to Stage ${readers.get(stage.id)} · ${stage.output}`
        : ran.length > 0 ? `returns ${rows}` : "returns the query result";
    head.append(label, element("span", "plan-stage-output", output));
    box.append(head);
    if (ran.length > 0) {
        const chips = element("div", "plan-stage-tasks");
        chips.append(...ran.map((task) => taskChip(task, workers.indexOf(task.worker))));
        box.append(chips);
    }
    const tree = element("ul", "plan-root");
    tree.append(planItem(stage.plan, stages));
    box.append(tree);
    return box;
}

// The stages from the root down to the first one that runs, so rows flow up the page.
function planTree(plan) {
    const stages = new Map(plan.stages.map((stage) => [stage.id, stage]));
    const readers = stageReaders(plan.stages);
    const ran = new Set(plan.stages.flatMap((stage) => (stage.ran ?? []).map((task) => task.worker)));
    // Colors follow the Cluster card's order, so a worker looks the same in both.
    const workers = [...workerOrder, ...[...ran].filter((url) => !workerOrder.includes(url)).sort()];
    let caption = `${plan.planner}. Each box is a stage that runs as one or more tasks on the workers. ` +
        "Rows flow up from the scans; an Exchange brings in an earlier stage's rows.";
    if (ran.size > 0) {
        caption += " The chips show which worker ran each task and how many rows it produced.";
    }
    const view = element("div", "plan-view");
    view.append(element("p", "plan-caption", caption));
    const canvas = element("div", "plan-canvas");
    for (const stage of [...plan.stages].reverse()) {
        canvas.append(stageBox(stage, stages, readers, workers));
    }
    view.append(canvas);
    return view;
}

// The text of a node, to tell whether the rewrite rules changed it.
function nodeKey(node) {
    return `${node.name}(${node.details.join(", ")})`;
}

function nodeKeys(node, keys = new Set()) {
    keys.add(nodeKey(node));
    node.children.forEach((child) => nodeKeys(child, keys));
    return keys;
}

// A logical plan as a tree. Operators whose text is not in `before` are marked as changed.
function logicalItem(node, before) {
    const item = element("li");
    const card = planNodeCard(node.name, node.details, operatorKind(node.name));
    if (before && !before.has(nodeKey(node))) {
        card.classList.add("is-changed");
        card.prepend(element("span", "plan-node-tag", "changed"));
    }
    item.append(card);
    if (node.children.length > 0) {
        item.append(childList(...node.children.map((child) => logicalItem(child, before))));
    }
    return item;
}

function logicalBox(title, node, before) {
    const box = element("section", "plan-stage logical-box");
    const head = element("div", "plan-stage-head");
    head.append(element("strong", "plan-stage-label", title));
    const tree = element("ul", "plan-root");
    tree.append(logicalItem(node, before));
    box.append(head, tree);
    return box;
}

function ruleList(phases) {
    const list = element("section", "rule-list");
    list.append(element("h3", "", "Rules fired"));
    if (phases.length === 0) {
        list.append(element("p", "rule-none", "No rule changed the plan."));
    }
    for (const phase of phases) {
        const block = element("div", "rule-phase");
        block.append(element("span", "rule-phase-name", phase.phase));
        for (const rule of phase.rules) {
            const chip = element("span", "rule-chip", rule.rule);
            chip.append(element("span", "rule-count", `×${rule.count}`));
            block.append(chip);
        }
        list.append(block);
    }
    return list;
}

// The logical plan from the SQL, the rules that rewrote it, and the result.
function optimizerView(plan) {
    const view = element("div", "plan-view");
    view.append(element("p", "plan-caption",
        "Like Calcite's HepPlanner, the optimizer rewrites the logical plan with rules, one phase " +
        "at a time, until no rule applies. Operators the rules added or changed are highlighted. " +
        "The rewritten plan then goes to the Volcano planner, which makes the stages."));
    const flow = element("div", "optimizer-flow");
    flow.append(
        logicalBox("Parsed plan", plan.logical),
        ruleList(plan.rules),
        logicalBox("Rewritten plan", plan.optimized, nodeKeys(plan.logical)),
    );
    view.append(flow);
    return view;
}

function ruleFirings(plan) {
    return plan.rules.flatMap((phase) => phase.rules).reduce((sum, rule) => sum + rule.count, 0);
}

function tasksRun(plan) {
    return plan.stages.reduce((sum, stage) => sum + (stage.ran ?? []).length, 0);
}

// The readouts over the results: the last answer's size, time and plan as big numbers, which
// count up from zero when the answer arrives.
const wholeNumber = (n) => Math.round(n).toLocaleString();

function countUp(node, target, format) {
    if (reducedMotion.matches || target === 0) {
        node.textContent = format(target);
        return;
    }
    const start = performance.now();
    const step = (now) => {
        const done = Math.min(1, (now - start) / 600);
        node.textContent = format(target * (1 - (1 - done) ** 3));
        if (done < 1) {
            requestAnimationFrame(step);
        }
    };
    requestAnimationFrame(step);
}

function readout(label, value, { format = wholeNumber, unit = "", text = null, warn = false } = {}) {
    const cell = element("div", "telemetry-cell");
    const shownValue = element("span", "telemetry-value");
    const number = element("span");
    shownValue.append(number);
    if (text !== null) {
        shownValue.classList.add("is-text");
        number.textContent = text;
    } else {
        countUp(number, value, format);
    }
    if (unit) {
        shownValue.append(element("span", "telemetry-unit", unit));
    }
    shownValue.classList.toggle("is-warn", warn);
    cell.append(element("span", "telemetry-label", label), shownValue);
    return cell;
}

function showTelemetry(reply) {
    const plan = reply.plan;
    const volcano = plan.planner.startsWith("Planner: Volcano");
    const cells = [];
    if (reply.kind === "rows") {
        cells.push(readout("Rows", reply.row_count));
    }
    cells.push(readout("Time", reply.elapsed_ms, {
        unit: "ms",
        format: (ms) => (reply.elapsed_ms < 10 ? ms.toFixed(1) : wholeNumber(ms)),
    }));
    cells.push(readout("Stages", plan.stages.length));
    if (reply.kind === "rows") {
        cells.push(readout("Tasks", tasksRun(plan)));
    }
    cells.push(readout("Rule firings", ruleFirings(plan)));
    cells.push(readout("Planner", 0, { text: volcano ? "Volcano" : "Fallback", warn: !volcano }));
    telemetry.replaceChildren(...cells);
    telemetry.hidden = false;
}

function renderView() {
    const view = chosenView[shown.kind];
    for (const button of resultViews.children) {
        button.setAttribute("aria-pressed", String(button.dataset.view === view));
    }
    const stages = plural(shown.plan.stages.length, "stage");
    if (view === "rows") {
        showTable(shown);
    } else if (view === "optimizer") {
        results.replaceChildren(optimizerView(shown.plan));
        resultsNote.textContent = `Logical plan rewrite · ${plural(ruleFirings(shown.plan), "rule firing")}`;
    } else if (view === "stages") {
        results.replaceChildren(planTree(shown.plan));
        if (shown.kind === "rows") {
            resultsNote.textContent = `Executed plan · ${stages} · ${plural(tasksRun(shown.plan), "task")}`;
        } else {
            resultsNote.textContent = `Distributed plan · ${stages}`;
        }
    } else {
        results.replaceChildren(element("pre", "plan-text", shown.plan.text));
        resultsNote.textContent = `Plan as text · ${stages}`;
    }
    // Trees are centered, so a tree wider than the box starts scrolled to its middle.
    results.scrollTop = 0;
    results.scrollLeft = view === "rows" || view === "text" ? 0 : (results.scrollWidth - results.clientWidth) / 2;
}

function showReply(reply) {
    shown = reply;
    resultViews.replaceChildren(...VIEWS[reply.kind].map((view) => {
        const button = element("button", "", VIEW_LABELS[view]);
        button.type = "button";
        button.dataset.view = view;
        return button;
    }));
    resultViews.hidden = false;
    showTelemetry(reply);
    renderView();
}

resultViews.addEventListener("click", (event) => {
    const button = event.target.closest("button");
    if (button && shown) {
        chosenView[shown.kind] = button.dataset.view;
        renderView();
    }
});

// With `explain`, asks for the query's plan only (EXPLAIN), leaving the editor as it is.
async function runQuery({ explain = false } = {}) {
    let sql = editor.value.trim();
    if (sql === "" || runButton.disabled) {
        return;
    }
    if (explain && !/^explain\b/i.test(sql)) {
        sql = `EXPLAIN ${sql}`;
    }
    const startedAt = Date.now();
    runButton.disabled = true;
    explainButton.disabled = true;
    runLabel.textContent = "Running…";
    results.classList.add("is-stale");
    showStatus("running", "Running query…");
    try {
        const response = await fetch("/api/query", {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({ sql }),
        });
        // Anything but JSON comes from another server on this port, not the coordinator.
        const reply = await response.json().catch(() => ({
            error: `The server answered ${response.status} without a query result.`,
        }));
        if (!response.ok || reply.error) {
            // 503: as many queries as the coordinator allows are running; the query never ran.
            showStatus("error", response.status === 503 ? "Cluster busy" : "Query failed");
            showMessage(reply.error, "results-error");
            remember({ sql, at: startedAt, ok: false, summary: "Failed", error: reply.error });
        } else {
            const summary = reply.kind === "rows"
                ? `${plural(reply.row_count, "row")} in ${milliseconds(reply.elapsed_ms)}`
                : `Plan explained in ${milliseconds(reply.elapsed_ms)}`;
            showStatus("ok", summary);
            showReply(reply);
            remember({ sql, at: startedAt, ok: true, summary });
        }
    } catch (error) {
        const message = `Cannot reach the coordinator: ${error.message}`;
        showStatus("error", "Query failed");
        showMessage(message, "results-error");
        remember({ sql, at: startedAt, ok: false, summary: "Failed", error: message });
    } finally {
        results.classList.remove("is-stale");
        runButton.disabled = false;
        explainButton.disabled = false;
        runLabel.textContent = "Run";
        refreshCluster();
    }
}

// Puts text in the editor through the browser's own editing, so ⌘Z / Ctrl+Z undoes it.
// With `replaceAll` it replaces the whole query; otherwise it goes in at the cursor.
function writeToEditor(text, replaceAll = false) {
    editor.focus();
    if (replaceAll) {
        editor.select();
    }
    if (!document.execCommand("insertText", false, text)) {
        editor.setRangeText(text, editor.selectionStart, editor.selectionEnd, "end");
        renderEditor(); // setRangeText fires no input event.
    }
}

// Replaces the query with `sql` and runs it, unless a query is already running: then the
// editor is left as it is.
function runText(sql) {
    if (runButton.disabled) {
        return;
    }
    writeToEditor(sql, true);
    runQuery();
}

// The editor's colors. The text is cut into tokens: comments, strings, numbers, words, and
// everything else. Words are colored as keywords, functions (a word before "("), or the
// names of tables from the Tables card.
const KEYWORDS = new Set(`
    select from where join inner left right full outer cross on and or not as group by order
    asc desc limit offset explain between is null true false date interval cast in like case
    when then else end having distinct union all exists with
`.trim().split(/\s+/));
const TOKEN = /(--[^\n]*)|('(?:[^']|'')*'?)|(\b\d+(?:\.\d+)?\b)|([A-Za-z_][A-Za-z0-9_$]*)(?=(\s*\()?)/g;
let tableNames = new Set();

function highlight(sql) {
    const parts = [];
    let at = 0;
    for (const match of sql.matchAll(TOKEN)) {
        const [text, comment, string, number, word, call] = match;
        let kind = null;
        if (comment) kind = "comment";
        else if (string) kind = "string";
        else if (number) kind = "number";
        else if (KEYWORDS.has(word.toLowerCase())) kind = "keyword";
        else if (call) kind = "function";
        else if (tableNames.has(word.toLowerCase())) kind = "table";
        if (kind) {
            parts.push(sql.slice(at, match.index), element("span", `code-${kind}`, text));
            at = match.index + text.length;
        }
    }
    parts.push(sql.slice(at));
    return parts;
}

let lineCount = 0;

// Redraws the colored copy and the line numbers from the text box.
function renderEditor() {
    const sql = editor.value;
    // A final empty line still needs its height in the copy.
    editorHighlight.replaceChildren(...highlight(sql.endsWith("\n") ? `${sql} ` : sql));
    const lines = sql.split("\n").length;
    if (lines !== lineCount) {
        lineCount = lines;
        editorLines.textContent = Array.from({ length: lines }, (_, i) => i + 1).join("\n");
    }
    followEditorScroll();
}

// The copy and the line numbers scroll with the text box.
function followEditorScroll() {
    editorHighlight.scrollTop = editor.scrollTop;
    editorHighlight.scrollLeft = editor.scrollLeft;
    editorLines.scrollTop = editor.scrollTop;
}

editor.addEventListener("input", renderEditor);
editor.addEventListener("scroll", followEditorScroll);

const compactNumber = new Intl.NumberFormat(undefined, { notation: "compact", maximumFractionDigits: 1 });

function tableEntry(table) {
    const details = element("details", "schema-table");
    details.dataset.name = table.name;

    const summary = element("summary");
    const preview = element("button", "table-preview", "Preview");
    preview.type = "button";
    preview.title = `Run SELECT * FROM ${table.name} LIMIT 100`;
    preview.addEventListener("click", (event) => {
        event.preventDefault(); // Keep the table open or closed as it was.
        runText(`SELECT *\nFROM ${table.name}\nLIMIT 100`);
    });
    const rows = element("span", "table-rows", compactNumber.format(table.rows));
    rows.title = plural(table.rows, "row");
    summary.append(element("span", "table-name", table.name), preview, rows);

    const columns = element("ul", "column-list");
    for (const column of table.columns) {
        const item = element("button", "column-item");
        item.type = "button";
        item.title = `Insert ${column.name}`;
        item.dataset.name = column.name;
        item.append(element("span", "", column.name), element("span", "column-type", column.type));
        item.addEventListener("click", () => writeToEditor(column.name));
        const li = element("li");
        li.append(item);
        columns.append(li);
    }

    details.append(summary, columns);
    const li = element("li");
    li.append(details);
    return li;
}

// Shows only the tables whose name or a column's name contains the filter text, and opens
// the tables that match through a column. Clearing the filter closes them again.
function filterTables() {
    const text = schemaFilter.value.trim().toLowerCase();
    for (const details of schemaList.querySelectorAll(".schema-table")) {
        const tableMatches = details.dataset.name.includes(text);
        let columnMatches = false;
        for (const item of details.querySelectorAll(".column-item")) {
            const matches = text === "" || tableMatches || item.dataset.name.includes(text);
            item.parentElement.hidden = !matches;
            columnMatches ||= text !== "" && item.dataset.name.includes(text);
        }
        details.parentElement.hidden = !(tableMatches || columnMatches);
        const openForFilter = columnMatches && !tableMatches;
        if (openForFilter && !details.open) {
            details.open = true;
            details.dataset.filterOpened = "yes";
        } else if (!openForFilter && details.dataset.filterOpened) {
            details.open = false;
        }
        if (!openForFilter) {
            delete details.dataset.filterOpened;
        }
    }
}

async function loadTables() {
    try {
        const response = await fetch("/api/tables");
        if (!response.ok) {
            throw new Error(`the server answered ${response.status}`);
        }
        const tables = await response.json();
        schemaNote.textContent = String(tables.length);
        if (tables.length === 0) {
            schemaList.replaceChildren(element("li", "side-message", "The catalog has no tables."));
            return;
        }
        schemaList.replaceChildren(...tables.map(tableEntry));
        filterTables(); // In case a filter was typed while the tables loaded.
        tableNames = new Set(tables.map((table) => table.name.toLowerCase()));
        renderEditor();
    } catch (error) {
        schemaList.replaceChildren(element("li", "side-message is-error", `Cannot load the tables: ${error.message}`));
    }
}

// The Cluster card: every worker's health, checked every few seconds while the page is in
// view, and after each query (which may have found a worker dead).
function workerRow(worker, index) {
    const row = element("li", "worker-row");
    const dot = element("span", "worker-dot");
    dot.style.setProperty("--worker-color", `var(--worker-${index % 6})`);
    let state;
    if (!worker.up) {
        row.classList.add("is-down");
        state = "down";
        row.title = "Did not answer the check.";
    } else if (worker.skipped) {
        row.classList.add("is-skipped");
        state = "recovering";
        row.title = "Failed during a query a few seconds ago, so new queries leave it out for now.";
    } else {
        state = `up · ${milliseconds(worker.latency_ms)}`;
    }
    const tasks = worker.tasks_run === null ? "no answer" : `${plural(worker.tasks_run, "task")} run`;
    row.append(
        dot,
        element("span", "worker-name", workerName(worker.url)),
        element("span", "worker-state", state),
        element("span", "worker-tasks", tasks),
    );
    return row;
}

// The block at the right end of the header: the workers' state at a glance, red when any
// worker is down or the coordinator does not answer.
function showHeaderLive(text, down) {
    headerLiveText.textContent = text;
    headerLive.classList.toggle("is-down", down);
    headerLive.hidden = false;
}

let checkingCluster = false;

async function refreshCluster() {
    if (checkingCluster) {
        return;
    }
    checkingCluster = true;
    try {
        const response = await fetch("/api/cluster");
        if (!response.ok) {
            throw new Error(`the server answered ${response.status}`);
        }
        const workers = await response.json();
        workerOrder = workers.map((worker) => worker.url);
        const up = workers.filter((worker) => worker.up && !worker.skipped).length;
        clusterNote.textContent = workers.length === 0 ? "" : `${up} of ${plural(workers.length, "worker")} up`;
        showHeaderLive(`${up}/${workers.length} workers up`, up < workers.length);
        workerList.replaceChildren(...(workers.length === 0
            ? [element("li", "side-message", "The coordinator has no workers.")]
            : workers.map(workerRow)));
    } catch (error) {
        clusterNote.textContent = "";
        showHeaderLive("Coordinator offline", true);
        workerList.replaceChildren(element("li", "side-message is-error", `Cannot reach the coordinator: ${error.message}`));
    } finally {
        checkingCluster = false;
    }
}

setInterval(() => {
    if (!document.hidden) {
        refreshCluster();
    }
}, 5000);

// The Examples menu: the TPC-H test queries. Picking one puts it in the editor and runs it.
function setExamplesOpen(open) {
    examplesMenu.hidden = !open;
    examplesButton.setAttribute("aria-expanded", String(open));
    if (open) {
        examplesMenu.querySelector("button")?.focus();
    }
}

function exampleItem(example) {
    const item = element("button", "example-item");
    item.type = "button";
    item.setAttribute("role", "menuitem");
    item.append(
        element("span", "example-name", example.name),
        element("span", "example-title", example.title),
        element("span", "example-hint", example.hint),
    );
    item.addEventListener("click", () => {
        setExamplesOpen(false);
        runText(example.sql);
    });
    return item;
}

async function loadExamples() {
    try {
        const response = await fetch("/api/examples");
        if (!response.ok) {
            return; // The menu stays hidden; the console works without it.
        }
        const examples = await response.json();
        examplesMenu.replaceChildren(...examples.map(exampleItem));
        examplesButton.hidden = examples.length === 0;
    } catch {
        // As above.
    }
}

examplesButton.addEventListener("click", () => setExamplesOpen(examplesMenu.hidden));

// Arrow keys move between the examples; Escape closes the menu.
examplesMenu.addEventListener("keydown", (event) => {
    const items = [...examplesMenu.children];
    const at = items.indexOf(document.activeElement);
    if (event.key === "ArrowDown" || event.key === "ArrowUp") {
        event.preventDefault();
        const step = event.key === "ArrowDown" ? 1 : -1;
        items[(at + step + items.length) % items.length].focus();
    } else if (event.key === "Escape") {
        setExamplesOpen(false);
        examplesButton.focus();
    }
});

// A click anywhere else, or moving focus out of the menu, closes it.
document.addEventListener("click", (event) => {
    if (!examplesMenu.hidden && !event.target.closest(".examples")) {
        setExamplesOpen(false);
    }
});
examplesMenu.addEventListener("focusout", (event) => {
    if (!event.relatedTarget?.closest(".examples")) {
        setExamplesOpen(false);
    }
});

// The History card: the queries run from this browser, newest first. They are kept in the
// browser's local storage, so they survive a reload and each visitor sees only their own.
const HISTORY_KEY = "mini-calcite.history";
const HISTORY_LIMIT = 50;

function loadHistory() {
    try {
        const saved = JSON.parse(localStorage.getItem(HISTORY_KEY) ?? "[]");
        // Skip anything malformed, in case the stored list was edited by hand.
        const valid = (entry) => typeof entry?.sql === "string" && typeof entry.at === "number";
        return Array.isArray(saved) ? saved.filter(valid) : [];
    } catch {
        return [];
    }
}

let pastQueries = loadHistory();

function saveHistory() {
    try {
        localStorage.setItem(HISTORY_KEY, JSON.stringify(pastQueries));
    } catch {
        // Storage is off or full: the history lasts until the page is closed.
    }
}

// Adds a run to the top. Running the same SQL again moves it up instead of listing it twice.
function remember(entry) {
    if (entry.error && entry.error.length > 500) {
        entry.error = `${entry.error.slice(0, 500)}…`;
    }
    pastQueries = [entry, ...pastQueries.filter((old) => old.sql !== entry.sql)].slice(0, HISTORY_LIMIT);
    saveHistory();
    renderHistory();
}

const fullTime = new Intl.DateTimeFormat(undefined, { dateStyle: "medium", timeStyle: "short" });
const shortDate = new Intl.DateTimeFormat(undefined, { month: "short", day: "numeric" });

function timeAgo(at, now) {
    const seconds = (now - at) / 1000;
    if (seconds < 45) return "just now";
    if (seconds < 3600) return `${Math.max(1, Math.floor(seconds / 60))} min ago`;
    if (seconds < 86400) return `${Math.floor(seconds / 3600)} h ago`;
    return shortDate.format(at);
}

// The SQL on one line without its comments, such as the title line of an example.
function oneLine(sql) {
    return sql.replace(/--.*$/gm, "").replace(/\s+/g, " ").trim();
}

function historyItem(entry, now) {
    const item = element("li", `history-item ${entry.ok ? "is-ok" : "is-failed"}`);

    const open = element("button", "history-open");
    open.type = "button";
    open.title = `Open in the editor:\n\n${entry.sql}`;
    const summary = element("span", "history-summary", entry.summary);
    if (entry.error) {
        summary.title = entry.error;
    }
    const time = element("span", "history-time", timeAgo(entry.at, now));
    time.dataset.at = String(entry.at);
    time.title = fullTime.format(entry.at);
    open.append(
        element("span", "history-dot"),
        element("span", "history-sql", oneLine(entry.sql)),
        summary,
        time,
    );
    open.addEventListener("click", () => writeToEditor(entry.sql, true));

    const run = element("button", "history-run", "Run");
    run.type = "button";
    run.title = "Run this query again";
    run.addEventListener("click", () => runText(entry.sql));

    item.append(open, run);
    return item;
}

function renderHistory() {
    const count = pastQueries.length;
    historyNote.textContent = count === 0 ? "" : count === 1 ? "1 query" : `${count} queries`;
    historyClear.hidden = count === 0;
    const now = Date.now();
    historyList.replaceChildren(...(count === 0
        ? [element("li", "results-message", "Queries you run show up here, newest first. Click one to open it in the editor.")]
        : pastQueries.map((entry) => historyItem(entry, now))));
}

historyClear.addEventListener("click", () => {
    if (confirm("Clear the query history in this browser?")) {
        pastQueries = [];
        saveHistory();
        renderHistory();
    }
});

// Another tab of the console changed the history.
window.addEventListener("storage", (event) => {
    if (event.key === HISTORY_KEY || event.key === null) {
        pastQueries = loadHistory();
        renderHistory();
    }
});

// Keeps "2 min ago" current without redrawing the list.
setInterval(() => {
    if (document.hidden) {
        return;
    }
    const now = Date.now();
    for (const time of historyList.querySelectorAll(".history-time")) {
        time.textContent = timeAgo(Number(time.dataset.at), now);
    }
}, 30000);

runButton.addEventListener("click", () => runQuery());
explainButton.addEventListener("click", () => runQuery({ explain: true }));
schemaFilter.addEventListener("input", filterTables);

editor.addEventListener("keydown", (event) => {
    if (event.key === "Enter" && (event.metaKey || event.ctrlKey)) {
        event.preventDefault();
        runQuery({ explain: event.shiftKey });
    }
});

// The shortcut list: "?" anywhere but in a text field, or the "?" button. Escape, the Close
// button or a click outside the list closes it.
shortcutsButton.addEventListener("click", () => shortcutsDialog.showModal());
document.getElementById("shortcuts-close").addEventListener("click", () => shortcutsDialog.close());
shortcutsDialog.addEventListener("click", (event) => {
    if (event.target === shortcutsDialog) {
        shortcutsDialog.close();
    }
});
document.addEventListener("keydown", (event) => {
    const typing = event.target.closest("textarea, input, select, [contenteditable]");
    if (event.key === "?" && !typing && !shortcutsDialog.open && !event.metaKey && !event.ctrlKey) {
        event.preventDefault();
        shortcutsDialog.showModal();
    }
});

renderEditor();
loadTables();
loadExamples();
refreshCluster();
renderHistory();
