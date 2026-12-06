/**
 * system_ui.js - First-launch disclaimer overlay, bootstrap progress pill,
 * GitHub update banner, Connect AI (MCP) modal, Report Issue modal, and Quit handler.
 */
(function () {
  "use strict";

  const BOOTSTRAP_POLL_MS = 2500;
  const MCP_CLIENT_HINTS = {
    claude: "macOS: ~/Library/Application Support/Claude/claude_desktop_config.json | Windows: %APPDATA%\\Claude\\claude_desktop_config.json",
    cursor: "~/.cursor/mcp.json (or .cursor/mcp.json in your workspace)",
    antigravity: "~/.gemini/antigravity/mcp_config.json",
  };

  let currentPrefs = {
    disclaimer_accepted: false,
    auto_check_updates: true,
    skipped_version: "",
  };
  let currentUpdateInfo = null;
  let cachedSystemInfo = null;
  let activeMcpTab = "claude";
  let currentDiagnostics = null;
  let bootstrapTimer = null;

  function $(id) {
    return document.getElementById(id);
  }

  function refreshIcons() {
    if (window.lucide && typeof window.lucide.createIcons === "function") {
      window.lucide.createIcons();
    }
  }

  async function fetchJson(url, options) {
    const resp = await fetch(url, options);
    if (!resp.ok) {
      throw new Error(`HTTP ${resp.status} for ${url}`);
    }
    return resp.json();
  }

  async function savePrefs(updates) {
    const updated = await fetchJson("/api/system/prefs", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(updates),
    });
    currentPrefs = Object.assign({}, currentPrefs, updated);
    return currentPrefs;
  }

  async function copyToClipboard(text, buttonEl, defaultLabel) {
    if (!text) return;
    let copied = false;
    try {
      if (navigator.clipboard && window.isSecureContext) {
        await navigator.clipboard.writeText(text);
        copied = true;
      }
    } catch (_err) {
      copied = false;
    }

    if (!copied) {
      const ta = document.createElement("textarea");
      ta.value = text;
      ta.setAttribute("readonly", "");
      ta.style.position = "fixed";
      ta.style.opacity = "0";
      document.body.appendChild(ta);
      ta.select();
      try {
        copied = document.execCommand("copy");
      } catch (_err) {
        copied = false;
      }
      document.body.removeChild(ta);
    }

    if (buttonEl && copied) {
      const labelSpan = buttonEl.querySelector("span");
      if (labelSpan) {
        labelSpan.textContent = "Copied!";
        setTimeout(() => {
          labelSpan.textContent = defaultLabel;
        }, 1800);
      }
    }
  }

  function showModal(id) {
    const el = $(id);
    if (!el) return;
    el.classList.remove("hidden");
    refreshIcons();
  }

  function hideModal(id) {
    const el = $(id);
    if (!el) return;
    el.classList.add("hidden");
  }

  // ==========================================
  // 1. Overview & Disclaimer Overlay
  // ==========================================
  function openDisclaimerModal(allowClose) {
    const closeBtn = $("closeDisclaimerModalBtn");
    const autoCheckbox = $("disclaimerAutoUpdateCheckbox");
    if (closeBtn) {
      closeBtn.classList.toggle("hidden", !allowClose);
    }
    if (autoCheckbox) {
      autoCheckbox.checked = currentPrefs.auto_check_updates !== false;
    }
    showModal("systemDisclaimerModal");
  }

  async function initPrefsAndDisclaimer() {
    try {
      currentPrefs = await fetchJson("/api/system/prefs");
    } catch (err) {
      console.warn("Failed to load system prefs:", err);
      openDisclaimerModal(false);
      return;
    }

    if (!currentPrefs.disclaimer_accepted) {
      openDisclaimerModal(false);
    }
  }

  async function handleAcceptDisclaimer() {
    const autoCheckbox = $("disclaimerAutoUpdateCheckbox");
    const autoCheck = autoCheckbox ? Boolean(autoCheckbox.checked) : true;
    const btn = $("acceptDisclaimerBtn");
    if (btn) btn.disabled = true;
    try {
      await savePrefs({
        disclaimer_accepted: true,
        auto_check_updates: autoCheck,
      });
      hideModal("systemDisclaimerModal");
      const updateAutoToggle = $("updateAutoCheckToggle");
      if (updateAutoToggle) {
        updateAutoToggle.checked = autoCheck;
      }
      if (!autoCheck) {
        hideModal("systemUpdateBanner");
      } else if (!currentUpdateInfo) {
        checkForUpdates();
      }
    } catch (err) {
      console.error("Failed to save disclaimer acceptance:", err);
    } finally {
      if (btn) btn.disabled = false;
    }
  }

  // ==========================================
  // 2. First-Run Bootstrap Status Polling
  // ==========================================
  function renderBootstrapPill(status) {
    const pill = $("systemBootstrapPill");
    const textEl = $("systemBootstrapText");
    if (!pill || !textEl) return;

    if (status && status.state === "running") {
      const pct = Number.isFinite(Number(status.progress)) ? Number(status.progress) : 0;
      textEl.textContent = `Syncing ${pct}%`;
      pill.title = status.message || "Initializing local market database";
      pill.classList.remove("hidden");
      pill.classList.add("inline-flex");
      return true;
    }

    pill.classList.add("hidden");
    pill.classList.remove("inline-flex");
    return false;
  }

  async function pollBootstrapStatus() {
    try {
      const status = await fetchJson("/api/system/bootstrap-status");
      const stillRunning = renderBootstrapPill(status);
      if (stillRunning) {
        bootstrapTimer = setTimeout(pollBootstrapStatus, BOOTSTRAP_POLL_MS);
      } else if (bootstrapTimer) {
        clearTimeout(bootstrapTimer);
        bootstrapTimer = null;
      }
    } catch (_err) {
      // Non-fatal; stop polling on transient failure
    }
  }

  // ==========================================
  // 3. GitHub Releases Update Banner
  // ==========================================
  function renderUpdateBanner(info) {
    const banner = $("systemUpdateBanner");
    if (!banner || !info || !info.update_available) return;

    currentUpdateInfo = info;
    const versionEl = $("updateBannerVersionText");
    const notesEl = $("updateBannerNotes");
    const downloadEl = $("updateDownloadLink");
    const toggleEl = $("updateAutoCheckToggle");

    if (versionEl) {
      versionEl.textContent = `v${info.latest_version} (current v${info.current_version})`;
    }
    if (notesEl) {
      const firstLine = String(info.release_notes || "")
        .split("\n")
        .map((s) => s.trim())
        .find(Boolean);
      notesEl.textContent = firstLine ? `— ${firstLine.slice(0, 90)}` : "";
    }
    if (downloadEl && info.release_url) {
      downloadEl.href = info.release_url;
    }
    if (toggleEl) {
      toggleEl.checked = info.auto_check_enabled !== false;
    }

    banner.classList.remove("hidden");
    refreshIcons();
  }

  async function checkForUpdates() {
    if (currentPrefs.auto_check_updates === false) return;
    try {
      const info = await fetchJson("/api/system/update-check");
      if (info && info.auto_check_enabled !== false && info.update_available) {
        renderUpdateBanner(info);
      }
    } catch (err) {
      console.debug("Update check skipped:", err);
    }
  }

  // ==========================================
  // 4. Connect AI (MCP) Modal
  // ==========================================
  function buildMcpSnippet(info, clientKey) {
    const serverEntry = {
      command: info.mcp_command || "python3",
      args: Array.isArray(info.mcp_args) ? info.mcp_args : [],
    };
    const payload = {
      mcpServers: {
        "indian-stock-terminal": serverEntry,
      },
    };
    if (clientKey === "antigravity") {
      // Antigravity mcp_config.json uses the same mcpServers schema
      return JSON.stringify(payload, null, 2);
    }
    return JSON.stringify(payload, null, 2);
  }

  function renderMcpTab(tabKey) {
    activeMcpTab = tabKey;
    document.querySelectorAll(".mcp-tab-btn").forEach((btn) => {
      const isActive = btn.getAttribute("data-mcp-tab") === tabKey;
      btn.classList.toggle("bg-white", isActive);
      btn.classList.toggle("dark:bg-slate-900", isActive);
      btn.classList.toggle("text-slate-900", isActive);
      btn.classList.toggle("dark:text-white", isActive);
      btn.classList.toggle("shadow-2xs", isActive);
      btn.classList.toggle("text-slate-500", !isActive);
      btn.classList.toggle("dark:text-slate-400", !isActive);
    });

    const hintEl = $("mcpClientPathHint");
    const codeEl = $("mcpConfigCodeBlock");
    if (hintEl) {
      hintEl.textContent = MCP_CLIENT_HINTS[tabKey] || "";
    }
    if (codeEl && cachedSystemInfo) {
      codeEl.textContent = buildMcpSnippet(cachedSystemInfo, tabKey);
    }
  }

  async function openConnectAiModal() {
    showModal("connectAiModal");
    const metaEl = $("mcpSystemMeta");
    const codeEl = $("mcpConfigCodeBlock");
    try {
      cachedSystemInfo = await fetchJson("/api/system/info");
      if (metaEl) {
        metaEl.textContent = "";
        const lines = [
          `Version: v${cachedSystemInfo.version} (${cachedSystemInfo.os} ${cachedSystemInfo.arch})`,
          `Data Dir: ${cachedSystemInfo.data_dir}`,
          `MCP Command: ${cachedSystemInfo.mcp_command} ${(cachedSystemInfo.mcp_args || []).join(" ")}`.trim(),
        ];
        lines.forEach((line) => {
          const div = document.createElement("div");
          div.textContent = line;
          metaEl.appendChild(div);
        });
      }
      renderMcpTab(activeMcpTab);
    } catch (err) {
      if (metaEl) metaEl.textContent = `Unable to load MCP metadata: ${err.message}`;
      if (codeEl) codeEl.textContent = "";
    }
  }

  // ==========================================
  // 5. Report Issue & Sanitized Diagnostics
  // ==========================================
  function renderDiagnostics(bundle) {
    currentDiagnostics = bundle;
    const previewEl = $("diagnosticsPreview");
    const issueLink = $("openGithubIssueLink");
    const crashAlert = $("reportCrashAlert");
    const crashSummary = $("reportCrashSummary");
    const crashDot = $("reportIssueCrashDot");

    if (crashDot) {
      crashDot.classList.toggle("hidden", !bundle.has_recent_crash);
    }
    if (crashAlert && crashSummary) {
      if (bundle.has_recent_crash && bundle.crash_marker) {
        crashAlert.classList.remove("hidden");
        crashSummary.textContent = `${bundle.crash_marker.error_type || "Error"}: ${bundle.crash_marker.message || ""}`;
      } else {
        crashAlert.classList.add("hidden");
      }
    }
    if (previewEl) {
      previewEl.textContent = bundle.diagnostics_text || "No diagnostics available.";
    }
    if (issueLink && bundle.github_issue_url) {
      issueLink.href = bundle.github_issue_url;
    }
  }

  async function openReportIssueModal() {
    showModal("reportIssueModal");
    const previewEl = $("diagnosticsPreview");
    if (previewEl) previewEl.textContent = "Loading sanitized diagnostics...";
    try {
      const bundle = await fetchJson("/api/system/diagnostics");
      renderDiagnostics(bundle);
    } catch (err) {
      if (previewEl) previewEl.textContent = `Failed to load diagnostics: ${err.message}`;
    }
  }

  async function checkRecentCrashIndicator() {
    try {
      const bundle = await fetchJson("/api/system/diagnostics?tail_lines=10");
      const crashDot = $("reportIssueCrashDot");
      if (crashDot) {
        crashDot.classList.toggle("hidden", !bundle.has_recent_crash);
      }
    } catch (_err) {
      // Ignore on startup
    }
  }

  // ==========================================
  // 6. Quit Terminal
  // ==========================================
  async function handleQuitTerminal() {
    const quitBtn = $("quitTerminalBtn");
    if (quitBtn) quitBtn.disabled = true;
    try {
      await fetch("/api/system/shutdown", { method: "POST" });
    } catch (_err) {
      // Server may close connection immediately while shutting down
    }
    showModal("systemShutdownOverlay");
  }

  // ==========================================
  // Event Wiring & Startup
  // ==========================================
  function bindEvents() {
    const acceptBtn = $("acceptDisclaimerBtn");
    if (acceptBtn) acceptBtn.addEventListener("click", handleAcceptDisclaimer);

    const openDisclaimerBtn = $("openDisclaimerBtn");
    if (openDisclaimerBtn) {
      openDisclaimerBtn.addEventListener("click", () => openDisclaimerModal(true));
    }

    const closeDisclaimerBtn = $("closeDisclaimerModalBtn");
    if (closeDisclaimerBtn) {
      closeDisclaimerBtn.addEventListener("click", () => hideModal("systemDisclaimerModal"));
    }

    const connectAiBtn = $("connectAiBtn");
    if (connectAiBtn) connectAiBtn.addEventListener("click", openConnectAiModal);

    const closeConnectAiBtn = $("closeConnectAiModalBtn");
    if (closeConnectAiBtn) {
      closeConnectAiBtn.addEventListener("click", () => hideModal("connectAiModal"));
    }

    const connectAiModal = $("connectAiModal");
    if (connectAiModal) {
      connectAiModal.addEventListener("click", () => hideModal("connectAiModal"));
    }

    document.querySelectorAll(".mcp-tab-btn").forEach((btn) => {
      btn.addEventListener("click", () => {
        renderMcpTab(btn.getAttribute("data-mcp-tab") || "claude");
      });
    });

    const copyMcpBtn = $("copyMcpConfigBtn");
    if (copyMcpBtn) {
      copyMcpBtn.addEventListener("click", () => {
        const codeEl = $("mcpConfigCodeBlock");
        copyToClipboard(codeEl ? codeEl.textContent : "", copyMcpBtn, "Copy JSON");
      });
    }

    const reportIssueBtn = $("reportIssueBtn");
    if (reportIssueBtn) reportIssueBtn.addEventListener("click", openReportIssueModal);

    const closeReportBtn = $("closeReportIssueModalBtn");
    if (closeReportBtn) {
      closeReportBtn.addEventListener("click", () => hideModal("reportIssueModal"));
    }

    const reportIssueModal = $("reportIssueModal");
    if (reportIssueModal) {
      reportIssueModal.addEventListener("click", () => hideModal("reportIssueModal"));
    }

    const copyDiagBtn = $("copyDiagnosticsBtn");
    if (copyDiagBtn) {
      copyDiagBtn.addEventListener("click", () => {
        const text = currentDiagnostics ? currentDiagnostics.diagnostics_text : "";
        copyToClipboard(text, copyDiagBtn, "Copy Diagnostics");
      });
    }

    const ackCrashBtn = $("ackCrashMarkerBtn");
    if (ackCrashBtn) {
      ackCrashBtn.addEventListener("click", async () => {
        try {
          await fetchJson("/api/system/diagnostics/ack", { method: "POST" });
          const crashAlert = $("reportCrashAlert");
          const crashDot = $("reportIssueCrashDot");
          if (crashAlert) crashAlert.classList.add("hidden");
          if (crashDot) crashDot.classList.add("hidden");
        } catch (err) {
          console.error("Failed to acknowledge crash marker:", err);
        }
      });
    }

    const updateSkipBtn = $("updateSkipBtn");
    if (updateSkipBtn) {
      updateSkipBtn.addEventListener("click", async () => {
        if (currentUpdateInfo && currentUpdateInfo.latest_version) {
          try {
            await savePrefs({ skipped_version: currentUpdateInfo.latest_version });
          } catch (err) {
            console.error("Failed to skip version:", err);
          }
        }
        hideModal("systemUpdateBanner");
      });
    }

    const updateLaterBtn = $("updateLaterBtn");
    if (updateLaterBtn) {
      updateLaterBtn.addEventListener("click", () => hideModal("systemUpdateBanner"));
    }

    const updateAutoToggle = $("updateAutoCheckToggle");
    if (updateAutoToggle) {
      updateAutoToggle.addEventListener("change", async (e) => {
        const enabled = Boolean(e.target.checked);
        try {
          await savePrefs({ auto_check_updates: enabled });
          if (!enabled) {
            hideModal("systemUpdateBanner");
          }
        } catch (err) {
          console.error("Failed to update auto_check_updates:", err);
        }
      });
    }

    const quitBtn = $("quitTerminalBtn");
    if (quitBtn) quitBtn.addEventListener("click", handleQuitTerminal);
  }

  async function initSystemUI() {
    bindEvents();
    refreshIcons();
    await initPrefsAndDisclaimer();
    pollBootstrapStatus();
    if (currentPrefs.disclaimer_accepted) {
      checkForUpdates();
    }
    checkRecentCrashIndicator();
  }

  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", initSystemUI);
  } else {
    initSystemUI();
  }
})();
