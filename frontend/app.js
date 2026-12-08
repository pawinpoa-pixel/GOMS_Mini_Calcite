// The query console: sends the SQL in the editor to the coordinator and reports the outcome.

const editor = document.getElementById("sql");
const runButton = document.getElementById("run");
const runLabel = document.getElementById("run-label");
const statusLine = document.getElementById("status");

const isMac = /mac|iphone|ipad/i.test(navigator.userAgentData?.platform ?? navigator.platform);
document.getElementById("shortcut").textContent = isMac ? "⌘ Enter" : "Ctrl Enter";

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

async function runQuery() {
    const sql = editor.value.trim();
    if (sql === "" || runButton.disabled) {
        return;
    }
    runButton.disabled = true;
    runLabel.textContent = "Running…";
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
            showStatus("error", reply.error);
        } else if (reply.kind === "rows") {
            showStatus("ok", `${plural(reply.row_count, "row")} in ${milliseconds(reply.elapsed_ms)}`);
        } else {
            showStatus("ok", `Plan explained in ${milliseconds(reply.elapsed_ms)}`);
        }
    } catch (error) {
        showStatus("error", `Cannot reach the coordinator: ${error.message}`);
    } finally {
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
