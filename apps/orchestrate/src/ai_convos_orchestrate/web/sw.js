// Orchestrate's service worker: only phone notifications. A push only means "something needs you" (its text is ignored). Every
// push shows a notification, also while Orchestrate is open: Safari revokes the permission of a site whose push shows none, and
// Chrome warns. A newer one replaces an older one. A tap brings an open Orchestrate tab forward and has it go to what needs you,
// or opens one at /#needs.
self.addEventListener("install", () => self.skipWaiting());
self.addEventListener("activate", (e) => e.waitUntil(self.clients.claim()));
// each push reports what became of it to the server log, the only place to see why a phone stayed silent
const report = (what) => fetch("/api/push", { method: "POST", headers: { "Content-Type": "application/json", "X-Orchestrate": "1" }, body: JSON.stringify({ report: what }) }).catch(() => {});
self.addEventListener("push", (e) => e.waitUntil(self.clients.matchAll({ type: "window" }).then((tabs) => self.registration.showNotification("Orchestrate", { body: "Something needs you", tag: "needs-you", renotify: true }).then(() => report(`shown (body ${e.data ? JSON.stringify(e.data.text()) : "none"}, permission ${Notification.permission}, ${tabs.length} tabs open)`), (err) => report(`failed: ${err}`)))));
self.addEventListener("notificationclick", (e) => {
  e.notification.close();
  e.waitUntil(self.clients.matchAll({ type: "window" }).then((tabs) => tabs[0] ? (tabs[0].postMessage("needs"), tabs[0].focus()) : self.clients.openWindow("/#needs")));
});
