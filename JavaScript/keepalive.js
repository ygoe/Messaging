// Keep the browser tab alive, don't freeze it, by holding a web lock
var releaseLock;
if (navigator?.locks?.request) {
	const promise = new Promise(resolve => releaseLock = resolve);
	navigator.locks.request("lock_" + Math.round(Math.random() * 1E16), { mode: "shared" }, () => promise);
}

// Release the lock again when no longer needed (optional)
releaseLock();
