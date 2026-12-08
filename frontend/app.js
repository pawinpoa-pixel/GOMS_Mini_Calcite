// The query console: sends the SQL in the editor to the coordinator and shows the result,
// and lists the tables it can query.

const editor = document.getElementById("sql");
const runButton = document.getElementById("run");
const runLabel = document.getElementById("run-label");
const statusLine = document.getElementById("status");
const results = document.getElementById("results");
const resultsNote = document.getElementById("results-note");
const schemaList = document.getElementById("schema-list");
const schemaNote = document.getElementById("schema-note");
const schemaFilter = document.getElementById("schema-filter");

const isMac = /mac|iphone|ipad/i.test(navigator.userAgentData?.platform ?? navigator.platform);
document.getElementById("shortcut").textContent = isMac ? "⌘ Enter" : "Ctrl Enter";

// Columns of these SQL types are numbers, aligned to the right.
const NUMERIC_TYPES = new Set(["BIGINT", "DOUBLE"]);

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
    results.replaceChildren(element("p", className, text));
}

function showTable(reply) {
    const numeric = reply.types.map((type) => NUMERIC_TYPES.has(type));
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

function showPlan(text) {
    results.replaceChildren(element("pre", "plan-text", text));
    resultsNote.textContent = "Distributed plan";
}

async function runQuery() {
    const sql = editor.value.trim();
    if (sql === "" || runButton.disabled) {
        return;
    }
    runButton.disabled = true;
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
            showStatus("error", "Query failed");
            showMessage(reply.error, "results-error");
            resultsNote.textContent = "";
        } else if (reply.kind === "rows") {
            showStatus("ok", `${plural(reply.row_count, "row")} in ${milliseconds(reply.elapsed_ms)}`);
            showTable(reply);
        } else {
            showStatus("ok", `Plan explained in ${milliseconds(reply.elapsed_ms)}`);
            showPlan(reply.text);
        }
    } catch (error) {
        showStatus("error", "Query failed");
        showMessage(`Cannot reach the coordinator: ${error.message}`, "results-error");
        resultsNote.textContent = "";
    } finally {
        results.classList.remove("is-stale");
        runButton.disabled = false;
        runLabel.textContent = "Run";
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
    }
}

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
        writeToEditor(`SELECT *\nFROM ${table.name}\nLIMIT 100`, true);
        runQuery();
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
            schemaList.replaceChildren(element("li", "schema-message", "The catalog has no tables."));
            return;
        }
        schemaList.replaceChildren(...tables.map(tableEntry));
    } catch (error) {
        schemaList.replaceChildren(element("li", "schema-message is-error", `Cannot load the tables: ${error.message}`));
    }
}

runButton.addEventListener("click", runQuery);
schemaFilter.addEventListener("input", filterTables);

editor.addEventListener("keydown", (event) => {
    if (event.key === "Enter" && (event.metaKey || event.ctrlKey)) {
        event.preventDefault();
        runQuery();
    }
});

loadTables();
