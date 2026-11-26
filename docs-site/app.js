(() => {
  "use strict";

  // Accessible tabs with selection-follows-focus, keyboard arrow fallback, and hidden="until-found" sync
  document.querySelectorAll("[data-tabs]").forEach((root) => {
    const tabs = Array.from(root.querySelectorAll('[role="tab"]'));
    const panels = Array.from(root.querySelectorAll('[role="tabpanel"]'));

    function selectTab(target) {
      tabs.forEach((tab, idx) => {
        const active = tab === target;
        tab.setAttribute("aria-selected", String(active));
        tab.toggleAttribute("focusgroupstart", active);
        tab.tabIndex = active ? 0 : -1;

        const panel = panels[idx];
        if (!panel) return;
        if (active) {
          panel.removeAttribute("hidden");
          panel.tabIndex = 0;
        } else {
          panel.hidden = "until-found";
          panel.removeAttribute("tabindex");
        }
      });
      target.scrollIntoView({ block: "nearest", inline: "nearest" });
    }

    tabs.forEach((tab, idx) => {
      tab.tabIndex = tab.getAttribute("aria-selected") === "true" ? 0 : -1;
      tab.addEventListener("click", () => selectTab(tab));
      tab.addEventListener("focus", () => selectTab(tab));
      tab.addEventListener("keydown", (e) => {
        if (e.key === "ArrowRight") {
          e.preventDefault();
          const next = tabs[(idx + 1) % tabs.length];
          next.focus();
        } else if (e.key === "ArrowLeft") {
          e.preventDefault();
          const prev = tabs[(idx - 1 + tabs.length) % tabs.length];
          prev.focus();
        } else if (e.key === "Home") {
          e.preventDefault();
          tabs[0].focus();
        } else if (e.key === "End") {
          e.preventDefault();
          tabs[tabs.length - 1].focus();
        }
      });
    });

    // Sync tab selection if browser find-in-page matches inside a hidden="until-found" panel
    panels.forEach((panel, idx) => {
      panel.addEventListener("beforematch", () => {
        if (tabs[idx]) selectTab(tabs[idx]);
      });
    });
  });

  // One-click copy buttons
  document.querySelectorAll("[data-copy]").forEach((btn) => {
    btn.addEventListener("click", async () => {
      const text = btn.getAttribute("data-copy") || "";
      try {
        await navigator.clipboard.writeText(text);
        const orig = btn.textContent;
        btn.textContent = "Copied!";
        setTimeout(() => {
          btn.textContent = orig;
        }, 1500);
      } catch {
        // Fallback ignored if clipboard unavailable
      }
    });
  });
})();
