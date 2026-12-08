// The query console: sends the SQL in the editor to the coordinator and shows the result.

const editor = document.getElementById("sql");
const runButton = document.getElementById("run");
const runLabel = document.getElementById("run-label");
const statusLine = document.getElementById("status");
const results = document.getElementById("results");
const resultsNote = document.getElementById("results-note");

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

runButton.addEventListener("click", runQuery);

editor.addEventListener("keydown", (event) => {
    if (event.key === "Enter" && (event.metaKey || event.ctrlKey)) {
        event.preventDefault();
        runQuery();
    }
});
