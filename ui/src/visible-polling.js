// The caller owns the initial load and any manual refreshes.
export function pollWhileVisible(refresh, interval) {
  const page = globalThis.document;
  if (!page) return null;

  let timer = page.hidden ? null : setInterval(refresh, interval);
  function onVisibilityChange() {
    if (page.hidden) {
      clearInterval(timer);
      timer = null;
    } else if (timer === null) {
      timer = setInterval(refresh, interval);
      refresh();
    }
  }

  page.addEventListener("visibilitychange", onVisibilityChange);
  return {
    stop() {
      clearInterval(timer);
      page.removeEventListener("visibilitychange", onVisibilityChange);
    },
  };
}
