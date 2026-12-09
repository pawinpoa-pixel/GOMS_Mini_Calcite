"use strict";

// The front page needs no script to read; this only adds a live cluster status and lets
// sections fade in as they scroll into view.

document.documentElement.classList.add("js");

// Sections fade in once, the first time they come into view.
const revealed = document.querySelectorAll(".stat, .statement, .section-head, .step, .feature-card, .finale");
if ("IntersectionObserver" in window) {
    const observer = new IntersectionObserver((entries) => {
        for (const entry of entries) {
            if (entry.isIntersecting) {
                entry.target.classList.add("is-in");
                observer.unobserve(entry.target);
            }
        }
    }, { threshold: 0.15 });
    for (const section of revealed) {
        section.classList.add("reveal");
        observer.observe(section);
    }
}

// "Cluster online · 3 of 3 workers up", from the same endpoint as the console's Cluster card.
const live = document.getElementById("live");
const liveText = document.getElementById("live-text");

async function showCluster() {
    try {
        const response = await fetch("/api/cluster");
        if (!response.ok) {
            return;
        }
        const workers = await response.json();
        const up = workers.filter((worker) => worker.up).length;
        liveText.textContent = up > 0
            ? `Cluster online · ${up} of ${workers.length} workers up`
            : "Cluster offline · no worker answers";
        live.classList.toggle("is-down", up < workers.length);
        live.hidden = false;
    } catch {
        // Opened without a coordinator behind it: leave the status out.
    }
}

showCluster();
setInterval(showCluster, 5000);
