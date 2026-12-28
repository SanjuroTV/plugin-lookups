// Lookups' queue page (a plugin's own script), Needs a choice: a pick, a pasted IMDb id or None of these is sent without reloading. While it's
// sent the row dims; then the row closes (at once with reduced motion), the totals change, the line under the panel's
// head says what happened, and focus moves to the next row's first choice. A refusal (a bad id, a resting provider)
// shows in the row's band and leaves the row. Without this script the forms post and the page reloads.
(function () {
  const panel = document.querySelector("[data-lookups-choices]");
  if (!panel) return;
  const said = panel.querySelector("[data-lookups-said]");
  const reduced = () => window.matchMedia("(prefers-reduced-motion: reduce)").matches;
  const number = new Intl.NumberFormat();

  function setTotals(data) {
    const queued = document.querySelector("[data-lookups-queued]");
    const choose = document.querySelector("[data-lookups-choose]");
    if (queued && Number.isFinite(data.queued)) queued.textContent = number.format(data.queued);
    if (choose && Number.isFinite(data.choose)) choose.textContent = number.format(data.choose);
  }

  function close(row) {
    const next = row.nextElementSibling || row.previousElementSibling;
    const done = () => {
      row.remove();
      const first = next && next.querySelector("button, input:not([type=hidden])");
      if (first) first.focus({ preventScroll: true });
      else {
        const list = panel.querySelector(".lookups-choices");
        if (list && !list.children.length) {
          const empty = document.createElement("p");
          empty.className = "cap-empty";
          empty.textContent = "Nothing else needs a choice.";
          list.replaceWith(empty);
        }
        said.focus({ preventScroll: true });
      }
    };
    if (reduced()) return done();
    const height = row.getBoundingClientRect().height;
    row.style.overflow = "hidden";
    row.animate(
      [
        { height: `${height}px`, opacity: 1 },
        { height: `${height}px`, opacity: 0, offset: 0.35 },
        { height: "0px", opacity: 0, paddingTop: "0px", paddingBottom: "0px", borderTopWidth: "0px" },
      ],
      { duration: 380, easing: "cubic-bezier(.2,.7,.2,1)", fill: "forwards" },
    ).finished.then(done, done);
  }

  panel.addEventListener("submit", async (event) => {
    const form = event.target;
    const row = form.closest("[data-lookups-job]");
    if (!row || row.classList.contains("is-sending")) {
      if (row) event.preventDefault();
      return;
    }
    event.preventDefault();
    const submitter = event.submitter;
    // Not `form.action`: None of these's button is named "action", which hides it.
    const action = (submitter && submitter.getAttribute("formaction")) || form.getAttribute("action");
    const body = new FormData(form, submitter || undefined);
    const error = row.querySelector("[data-lookups-error]");
    row.classList.add("is-sending");
    row.setAttribute("aria-busy", "true");
    let data = null;
    try {
      const response = await fetch(action, { method: "POST", body, headers: { "X-Requested-With": "fetch" } });
      if (response.headers.get("content-type")?.includes("json")) data = await response.json();
      else if (!response.ok) data = { done: false, message: "That didn’t work. Reload the page and try again." };
    } catch (_error) {
      data = { done: false, message: "The server didn’t answer. Try again." };
    }
    row.classList.remove("is-sending");
    row.removeAttribute("aria-busy");
    if (!data) data = { done: false, message: "That didn’t work. Reload the page and try again." };
    setTotals(data);
    if (data.done) {
      error.hidden = true;
      said.textContent = `${row.dataset.lookupsName}: ${data.message.charAt(0).toLowerCase()}${data.message.slice(1)}`;
      close(row);
    } else {
      error.textContent = data.message;
      error.hidden = false;
    }
  });
})();
