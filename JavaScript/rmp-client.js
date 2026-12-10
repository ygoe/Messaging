(function (root, factory) {
	// Environment detection
	if (typeof module === "object" && module && typeof module.exports === "object") {
		// Node.js
		module.exports = factory(root, require("ws"));
	}
	else {
		// Browser global object (root is window)
		Object.assign(root, factory(root, root.WebSocket));
	}
}(this, function (root, WebSocket) {
	"use strict";

	// Creates a client for the Routed Messaging Protocol (RMP) that connects to a router over a
	// WebSocket. Call connect() to establish the connection.
	function RmpClient() {
		// ========== Request action definitions ==========

		const actionPing = "ping";
		const actionWatchdog = "watchdog";
		const actionObserve = "observe";
		const actionUnobserve = "unobserve";
		const actionPost = "post";
		const actionAbort = "abort";
		const actionProgress = "progress";
		const actionInit = "init";

		// ========== Private fields ==========

		const instance = this;
		let webSocket;
		let isHandshakeComplete = false;
		let handshakeStep = 0;
		let connectPromise;
		let msgCounter = 0;
		let recvBuffer = "";
		const awaitedResponses = new Map();
		const abortControllers = new Map();
		const progressHandlers = new Map();
		const postHandlers = new Map();
		const existHandlers = new Map();
		let watchdogSendInterval;
		let watchdogSendTimeout;
		let watchdogReceiveInterval;
		let watchdogReceiveTimeout;
		let logMessages = false;
		let logRawMessages = false;
		let logPostDataConverters = [];

		// Reconnect state, kept over calling connect()
		let desiredConnection = false;
		let desiredUri = null;
		const desiredObservations = [];
		// The router returns no handle for an existence observation and unobserves it by its topic
		const desiredExistenceObservations = new Map();
		let desiredWatchdogSendInterval;
		let isReconnecting = false;
		let reconnectSuspended = false;
		let reconnectPending = false;
		let reconnectMinDelayMs = 500;   // Allow window.unload to call close before the reconnect takes place (and will fail)
		let reconnectMaxDelayMs = 30000;
		let reconnectDelayFactor = 1.2;
		let reconnectInitDelayMs = 0;
		let reconnectResetAfterConnectionDurationMs = 10000;
		let lastConnectTime;
		let connectStartTime;
		let connectTimeout;
		let connectTimeoutMs = 10000;   // A connect attempt taking longer is given up
		let reconnectDelay = reconnectMinDelayMs;
		let reconnectTimeout;
		let everConnected = false;

		// Connection send buffer
		let sendBuffer = "";
		let sendTimeout;
		let sendBufferStartTime;
		let sendBufferWaitMs = 20;
		let sendBufferMaxWaitMs = 500;
		let sendBufferMaxSize = 10_000;

		// Work around Firefox bug https://bugzilla.mozilla.org/show_bug.cgi?id=896666
		const isFirefox = (root.document && "MozOrient" in document.body.style) || typeof InstallTrigger !== "undefined";   // Source: Frontfire, extended for Node.js
		if (isFirefox)
			reconnectInitDelayMs = 4000;

		// ========== Public properties ==========

		// Gets a value indicating whether the client is connected to the router.
		Object.defineProperty(instance, "isConnected", {
			get: () => webSocket.readyState === WebSocket.OPEN && isHandshakeComplete
		});

		// Gets or sets a value indicating whether all sent and received messages are logged to the
		// console.
		Object.defineProperty(instance, "logMessages", {
			get: () => logMessages,
			set: value => logMessages = !!value
		});

		// Gets or sets a value indicating whether all sent and received messages are logged to the
		// console as their raw objects. Only regarded if logMessages is true.
		Object.defineProperty(instance, "logRawMessages", {
			get: () => logRawMessages,
			set: value => logRawMessages = !!value
		});

		// Gets or sets a value indicating whether the automatic reconnect is currently suspended.
		Object.defineProperty(instance, "reconnectSuspended", {
			get: () => reconnectSuspended,
			set: value => {
				reconnectSuspended = value;
				diagnostic("suspended", { value: reconnectSuspended });
				if (!reconnectSuspended && reconnectPending) {
					reconnectPending = false;
					instance.reconnectNow();
				}
			}
		});

		// Gets an object that describes the current connection state, for diagnostic purposes.
		//
		// socket (string): The state of the WebSocket: none, connecting, open, closing or closed.
		// handshake (bool): Indicates whether the handshake is complete.
		// desired (bool): Indicates whether a connection is desired. false after close().
		// suspended (bool): The value of the reconnectSuspended property.
		// pending (bool): Indicates whether a reconnect waits for the suspension to end.
		// reconnecting (bool): Indicates whether the current attempt restores a lost connection.
		// delayMs (int): The delay before the next reconnect attempt.
		Object.defineProperty(instance, "connectionState", {
			get: () => ({
				socket: getSocketStateName(),
				handshake: isHandshakeComplete,
				desired: desiredConnection,
				suspended: reconnectSuspended,
				pending: reconnectPending,
				reconnecting: isReconnecting,
				delayMs: reconnectDelay
			})
		});

		// ========== Public callback properties ==========

		// Called after successful complete handshake. The function receives an object with the
		// following properties as parameter:
		//
		// reconnected (bool): true if reconnected; false for an initial connect.
		// restored (bool): Indicates whether all previous observations were successfully
		//   restored in case of a reconnect. If false, some observations may still have been
		//   successfully set.
		instance.onConnect = null;

		// Called when the WebSocket is closed or the connection failed. The function receives an
		// object with the following properties as parameter:
		//
		// code: The value of event.code.
		// reason: The value of event.reason.
		// wasClean: The value of event.wasClean.
		// event (Event): The entire event instance. Missing if the lost connection was detected by
		//   the client instead of the WebSocket.
		// reconnecting (bool): Indicates whether a reconnect is tried.
		instance.onClose = null;

		// Called when an error occurs. The function receives an object with the following
		// properties as parameter:
		//
		// error: The Error instance that occured.
		// fromWebSocket (bool): Only set and true if the WebSocket's error event was triggered.
		// event: The WebSocket's error event instance.
		instance.onError = null;

		// Called for every event that affects the connection state, for diagnostic purposes. The
		// function receives the event name and an object with additional data, which may be
		// undefined.
		//
		// Event names: connect, open, handshake, close, error, connectTimeout, watchdogTimeout,
		// reconnectScheduled, reconnectPending, reconnectNow, checkConnection, suspended
		instance.onDiagnostic = null;

		// Called when the router offers authentication methods in the connection handshake. The
		// function receives an object with the following properties as parameter:
		//
		// methods (string[]): The authentication methods offered by the router.
		//
		// The function is expected to return an object with properties that will be added to the
		// response handshake towards the router. If no callback function is set or any other type
		// is returned, nothing will be added to the response handshake. The router may drop the
		// connection if its authentication requirements are not met by this client response.
		instance.authenticateHandler = null;

		// Called when a post or init request is received from the router. The function receives the
		// following parameters:
		//
		// topic (string): The topic of the post item or init items.
		// itemOrItems: The post item or an Array of init post items.
		//   Attention! If the callee needs to transform the post items in any way, it must not do
		//   so in a way that mutates the passed array or objects. Multiple callees may exist and
		//   each one of them wants the original data. Always make a copy when modifying this data!
		// abortSignal (AbortSignal): A signal that indicates the cancellation of the post call by
		//   the caller.
		// reportProgress: A function that reports a progress back to the caller. The function
		//   expects a value as single parameter.
		//
		// For post requests, the itemOrItems parameter receives an object with the following
		// properties:
		//
		// topic (string): The topic of the item.
		// data: The item data.
		// time (Date): The time of the item.
		// self (bool): Indicates whether the item was sent by the local client.
		// confirm (bool): Indicates whether the sender requested a confirmation from the observers.
		// exists (bool): Indicates whether the observer has appeared or disappeared (only set when
		//   observing the existence of a topic observer; not for init requests).
		//
		// For init requests, an Array of objects with the same properties is passed. The array may
		// be empty if there is no historic data available.
		//
		// If the confirm flag is set to true, the function is expected to return a value that is
		// sent in the data field of the response message to the router. If the function returns a
		// Promise, it will be awaited and its result will be used. For init requests, there will be
		// no confirmations requested and the function does not need to return anything.
		instance.onPost = null;

		// ========== Public methods ==========

		// Configures the reconnect behaviour.
		//
		// minDelayMs (int): The initial delay before a reconnect, in milliseconds.
		// maxDelayMs (int): The maximum delay before a reconnect, in milliseconds.
		// delayFactor (float): The factor by which to increase the delay time with each try.
		//   A small random jitter is added to the delay factor to avoid many clients reconnecting
		//   synchronously all at once after a router outage.
		// resetAfterConnectionDurationMs (int): The minimum duration of a connection, in
		//   milliseconds, after that the reconnect delay will be reset to its initial value. This
		//   avoids repeated quick reconnects when the connection did not survive long enough to be
		//   considered successful.
		instance.configureReconnect = function (minDelayMs, maxDelayMs, delayFactor, resetAfterConnectionDurationMs) {
			reconnectMinDelayMs = Math.max(500, minDelayMs);
			reconnectMaxDelayMs = Math.max(minDelayMs, maxDelayMs);
			reconnectDelayFactor = Math.min(Math.max(1, delayFactor), 100);
			reconnectResetAfterConnectionDurationMs = Math.max(0, resetAfterConnectionDurationMs);
		};

		// Configures the send buffer. The buffer is enabled by default.
		// To disable the send buffer, set maxSize to 0.
		//
		// waitMs (int): The wait time to collect more data to send, in milliseconds.
		// maxWaitMs (int): The maximum time to wait after the first buffered data, in milliseconds.
		// maxSize (int): The maximum number of bytes to buffer and send together.
		instance.configureSendBuffer = function (waitMs, maxWaitMs, maxSize) {
			sendBufferWaitMs = waitMs;
			sendBufferMaxWaitMs = maxWaitMs;
			sendBufferMaxSize = maxSize;
		};

		// Adds a converter function for logging post request data. This allows more concise logging
		// in applications. Each added converter is called in the order they were added. If a
		// converter returns undefined, the next converter is called. Finally, the message data is
		// logged unconverted.
		//
		// The converter function receives the following parameters:
		//
		// data (any): The message data.
		// topic (string): The topic of the post item.
		//
		// If the converter returns a non-empty array of strings, the items are used as separate
		// console.log arguments and the first item may contain "%c" directives that are styled with
		// CSS styles from each next string in the array.
		instance.addLogPostDataConverter = function (converter) {
			if (typeof converter !== "function")
				throw new Error("Converter must be a function.");

			logPostDataConverters.push(converter);
		};

		// Connects to the router at the specified URI.
		//
		// uri (string): The URI to connect to.
		// autoReconnect (bool): Specifies whether the client shall reconnect when the connection
		//   failed or was lost other than calling the close() method.
		//
		// Returns a queryable Promise that resolves when the connection was established (including
		// handshake) or rejects when the connection failed and no reconnect was requested. The
		// Promise of a still pending connect attempt that is superseded by this call is rejected.
		//
		// Reconnects run forever until the close() method is called. The delays between reconnects
		// start at reconnectMinDelayMs and are increased by approximately reconnectDelayFactor with
		// every try up to reconnectMaxDelayMs.
		instance.connect = function (uri, autoReconnect) {
			// A previous socket must not report anything anymore, it would interfere with the state
			// of the new connection
			detachWebSocket();

			// Reset state, see variable definitions above
			isHandshakeComplete = false;
			handshakeStep = 0;
			msgCounter = 0;
			recvBuffer = "";
			awaitedResponses.clear();
			abortControllers.clear();
			progressHandlers.clear();
			// Data left over from the previous connection must not be sent on the new one, it would
			// appear before its handshake or corrupt the next message
			clearTimeout(sendTimeout);
			sendBuffer = "";
			sendBufferStartTime = null;
			lastConnectTime = undefined;   // undefined (unlike null) converts to NaN which compares to nothing
			connectStartTime = performance.now();

			desiredConnection = !!autoReconnect;
			desiredUri = uri;
			diagnostic("connect", { reconnecting: isReconnecting });

			webSocket = new WebSocket(uri, "rmp");
			webSocket.binaryType = "arraybuffer";
			webSocket.onopen = onWebSocketOpen.bind(instance);
			webSocket.onmessage = onWebSocketMessage.bind(instance);
			webSocket.onclose = onWebSocketClose.bind(instance);
			webSocket.onerror = onWebSocketError.bind(instance);

			// An attempt that never completes is reported by nothing else: the socket raises no
			// close event while it is connecting, and the watchdog only starts with the handshake
			clearTimeout(connectTimeout);
			connectTimeout = setTimeout(() => {
				diagnostic("connectTimeout");
				dropConnection();
			}, connectTimeoutMs);

			if (!connectPromise || !isReconnecting) {
				// The attempt this Promise belongs to is given up, nothing would ever fulfil it.
				// A reconnect keeps its Promise, it continues the attempt.
				connectPromise?.reject(new Error("Connection attempt superseded."));
				connectPromise = makePromise();
			}
			return connectPromise;
		};

		// Closes the connection to the router and aborts any reconnect.
		instance.close = function () {
			sendBufferedData();

			desiredConnection = false;
			desiredUri = undefined;
			desiredObservations.length = 0;
			desiredExistenceObservations.clear();
			isReconnecting = false;
			reconnectPending = false;
			clearTimeout(reconnectTimeout);
			reconnectDelay = reconnectMinDelayMs;

			closeInternal(true);
		};

		// Reconnects to the router immediately instead of waiting for the pending reconnect delay.
		//
		// Returns true if a reconnect was started or is already in progress; false if the client is
		// connected or was closed with the close() method.
		//
		// The reconnect delay is reset to its initial value so that further attempts start over
		// with short delays. Call this when the environment suggests that a connection is possible
		// again, e.g. when a suspended page becomes visible or the network is available again.
		instance.reconnectNow = function () {
			if (!desiredConnection || instance.isConnected) {
				diagnostic("reconnectNow", { action: !desiredConnection ? "notDesired" : "connected" });
				return false;
			}
			// Let a recently started connection attempt finish. An older one is considered stuck,
			// which happens when the browser has suspended the page while connecting.
			if (webSocket?.readyState === WebSocket.CONNECTING &&
				performance.now() - connectStartTime < connectTimeoutMs) {
				diagnostic("reconnectNow", {
					action: "attemptRunning",
					sinceMs: Math.round(performance.now() - connectStartTime)
				});
				return true;
			}
			diagnostic("reconnectNow", { action: "start" });

			clearTimeout(reconnectTimeout);
			reconnectPending = false;
			reconnectDelay = reconnectMinDelayMs;
			isReconnecting = everConnected;
			instance.connect(desiredUri, true);
			return true;
		};

		// Checks whether the connection to the router is still alive and reconnects immediately if
		// it is not.
		//
		// timeoutMs (int): The time to wait for the router's response, in milliseconds. Default is
		//   5000.
		//
		// Returns a Promise resolving to true if the connection is alive; false if it is lost and a
		// reconnect was started, or if the client was closed with the close() method.
		//
		// A browser that has suspended the page, like mobile browsers do with background tabs, may
		// not report a connection that was lost in the meantime. Neither the close event nor the
		// watchdog timer can detect that, so the connection needs to be probed after the page was
		// resumed.
		instance.checkConnection = async function (timeoutMs) {
			if (!desiredConnection) {
				diagnostic("checkConnection", { result: "notDesired" });
				return false;
			}
			if (!instance.isConnected) {
				diagnostic("checkConnection", { result: "notConnected" });
				instance.reconnectNow();
				return false;
			}

			let pingPromise;
			let timeout;
			try {
				pingPromise = instance.ping(1);
				await Promise.race([
					pingPromise,
					new Promise((resolve, reject) => {
						timeout = setTimeout(
							() => reject(new Error("Ping timeout.")),
							timeoutMs > 0 ? timeoutMs : 5000);
					})
				]);
				diagnostic("checkConnection", { result: "alive" });
				return true;
			}
			catch {
				if (pingPromise?.isPending)
					pingPromise.abort();
				// If the socket has reported the close itself, the reconnect is already running
				let lost = instance.isConnected;
				diagnostic("checkConnection", { result: lost ? "lost" : "closed" });
				if (lost)
					dropConnection();
				return false;
			}
			finally {
				clearTimeout(timeout);
			}
		};

		// Sends a ping request to the router, waits for the response and measures the roundtrip
		// time and system time difference to the router.
		//
		// count (int): The number of ping requests to send. The first requests will not be
		//   considered for the time measurements. Default is 1.
		//
		// Returns a queryable and abortable Promise resolving to the last response message, or
		// rejected with a RemoteError on an error response. On success, the response will be
		// extended with the properties "rtt" (roundtrip time in milliseconds) and "diff"
		// (difference between local and router time in milliseconds).
		instance.ping = function (count) {
			if (count < 1)
				throw new Error("Count must be at least 1.");

			let promise;
			promise = makePromise(() => promise.reject(new Error("Operation aborted.")));

			count = +count || 1;
			let round = 1;
			let skipRounds = Math.min(count - 1, 2);
			let rttSum = 0;
			let sendTime = Date.now();
			sendWithResponse({ action: actionPing }).then(onPingResponse, onError);
			return promise;

			function onPingResponse(response) {
				if (promise.isAborted)
					return;
				if (round > skipRounds) {
					rttSum += Date.now() - sendTime;
				}
				if (round === count) {
					response.rtt = rttSum / (count - skipRounds);
					if (response.time)
						response.diff = Date.now() - (parseDate(response.time).getTime() + response.rtt / 2);
					promise.resolve(response);
					return;
				}
				setTimeout(() => {
					round++;
					sendTime = Date.now();
					if (!instance.isConnected)
						promise.reject(new Error("Connection closed."));
					if (promise.isAborted || promise.isRejected)
						return;
					sendWithResponse({ action: actionPing }).then(onPingResponse, onError);
				}, 1000);
			}

			function onError(error) {
				promise.reject(error);
			}
		};

		// Sets the connection watchdog interval, informs the router and waits for the response.
		//
		// intervalSeconds (int): The watchdog interval, in seconds.
		//
		// Returns a queryable Promise resolving to the response message, or rejected with a
		// RemoteError on an error response.
		instance.watchdog = function (intervalSeconds) {
			if (intervalSeconds < 0)
				throw new Error("Interval must be at least 0.");

			let message = {
				action: actionWatchdog,
				interval: intervalSeconds
			};
			let promise = sendWithResponse(message);
			promise.then(response => {
				desiredWatchdogSendInterval = watchdogSendInterval = intervalSeconds;
				updateWatchdogSendTimer();
			}, () => { });
			return promise;
		};

		// Sends an observe request to the router and waits for the response.
		//
		// topic (string): The topic (pattern) to observe.
		// options (object): An object with the following optional properties:
		// - startTime: The start time of historic data to retrieve.
		// - endTime: The end time of historic data to retrieve.
		// - startCount (int): The additional start count of historic items to retrieve before now
		//   or the startTime.
		// - endCount (int): The additional end count of historic items to retrieve after the
		//   endTime.
		// - priority (int): The priority of the observer. Higher values indicate a higher priority.
		// - exclusive (bool): Specifies whether the observer shall be exclusive for the topic.
		// - requireAuth (string): The required client authorization to notify this observer.
		// - autoRestore (bool): Specifies whether the observation will be restored on reconnect.
		//   Default: true.
		// - handler (function): A function that is called for all post items received for this
		//   topic. No topic pattern allowed when using this. The function receives the following
		//   parameters:
		//   - topic (string): The topic of the post item or init items.
		//   - itemOrItems: The post item or an Array of init post items.
		//   - abortSignal (AbortSignal): A signal that indicates the cancellation of the post call
		//     by the caller.
		//   - reportProgress: A function that reports a progress back to the caller. The function
		//     expects a value as single parameter.
		//
		// Returns a queryable Promise resolving to the response message, or rejected with a
		// RemoteError on an error response.
		//
		// When setting a handler, the observed topic is added to a list and a post message for that
		// topic will be handled by the specified handler function instead of the onPost callback.
		// Only a single handler will be set for a particular topic. Calling observe() for the same
		// topic again with a different handler will replace the previous handler. Calling
		// unobserve() for this topic will remove the last assigned handler.
		//
		// Overlapping observe and unobserve requests of the same topic, including the automatic
		// restore after a reconnect, end in an undefined state. Await a request before sending a
		// contradicting one, and change observations after a reconnect only once onConnect was
		// called.
		instance.observe = function (topic, options) {
			if (typeof topic !== "string" || topic.trim() === "")
				throw new Error("Missing topic.");
			if (options?.handler && typeof options?.handler !== "function")
				throw new Error("Handler must be a function if set.");
			if (options?.handler && topic.match(/[*?[{]/))
				throw new Error("Topic must not be a pattern when using a handler function.");

			let message = {
				action: actionObserve,
				topic: topic
			};
			if (isSet(options?.startTime)) message.start = serializeDate(options.startTime);
			if (isSet(options?.endTime)) message.end = serializeDate(options.endTime);
			if (isSet(options?.startCount)) message.startCount = +options.startCount;
			if (isSet(options?.endCount)) message.endCount = +options.endCount;
			if (isSet(options?.priority)) message.priority = +options.priority;
			if (isSet(options?.exclusive)) message.exclusive = !!options.exclusive;
			if (isSet(options?.requireAuth)) message.requireAuth = options.requireAuth + "";
			let now = Date.now();
			let relativeStart;
			if (isSet(options?.startTime))
				relativeStart = now - message.start;
			let relativeEnd;
			if (isSet(options?.endTime))
				relativeEnd = now - message.end;

			// Register handler now because events may come in before the confirmation response
			if (options?.handler)
				postHandlers.set(topic, options.handler);

			let promise = sendWithResponse(message);
			promise.then(response => {
				if (options?.autoRestore !== false && isSet(response.handle)) {
					setDesiredObservation({
						topic: topic,
						relativeStart: relativeStart,
						relativeEnd: relativeEnd,
						startCount: options?.startCount,
						endCount: options?.endCount,
						priority: options?.priority,
						exclusive: options?.exclusive,
						requireAuth: options?.requireAuth,
						handler: options?.handler
					}, response.handle);
				}
			}, () => {
				// Revert registration
				if (options?.handler)
					postHandlers.delete(topic);
			});
			return promise;
		};

		// Sends an observe request to the router and waits for the response.
		//
		// topic (string): The topic whose observer existence to observe.
		// options (object): An object with the following optional properties:
		// - autoRestore (bool): Specifies whether the observation will be restored on reconnect.
		//   Default: true.
		// - handler (function): A function that is called for all observer existence notifications
		//   received for this topic.
		//
		// Returns a queryable Promise resolving to the response message, or rejected with a
		// RemoteError on an error response.
		//
		// Overlapping observe and unobserve requests of the same topic, including the automatic
		// restore after a reconnect, end in an undefined state. Await a request before sending a
		// contradicting one, and change observations after a reconnect only once onConnect was
		// called.
		instance.observeExists = function (topic, options) {
			if (typeof topic !== "string" || topic.trim() === "")
				throw new Error("Missing topic.");
			if (options?.handler && typeof options?.handler !== "function")
				throw new Error("Handler must be a function if set.");
			if (topic.match(/[*?[{]/))
				throw new Error("Topic must not be a pattern for existence observers.");

			let message = {
				action: actionObserve,
				existsTopic: topic
			};

			// Register handler now because events may come in before the confirmation response
			if (options?.handler)
				existHandlers.set(topic, options.handler);

			let promise = sendWithResponse(message);
			promise.then(response => {
				// Kept whether the router has added it or not: the router does not add it again when
				// the client already observes the existence of the topic, e.g. without autoRestore
				if (options?.autoRestore !== false) {
					let previousObservation = desiredExistenceObservations.get(topic);
					desiredExistenceObservations.set(topic, {
						topic: topic,
						existence: true,
						handler: options?.handler ?? previousObservation?.handler
					});
				}
			}, () => {
				// Revert registration
				if (options?.handler)
					existHandlers.delete(topic);
			});
			return promise;
		};

		// Sends an unobserve request to the router and waits for the response.
		//
		// topicOrHandle
		//   (string): The topic (pattern) to stop observing.
		//   (int): The handle provided from a previous observe request.
		//
		// Returns a queryable Promise resolving to the response message, or rejected with a
		// RemoteError on an error response.
		//
		// If a handler function was added with the corresponding observe() call, it is removed from
		// the list after a successful router response.
		//
		// Overlapping observe and unobserve requests of the same topic, including the automatic
		// restore after a reconnect, end in an undefined state. Await a request before sending a
		// contradicting one, and change observations after a reconnect only once onConnect was
		// called.
		instance.unobserve = function (topicOrHandle) {
			let message = {
				action: actionUnobserve
			};
			if (typeof topicOrHandle === "number")
				message.handle = topicOrHandle;
			else
				message.topic = topicOrHandle + "";

			let promise = sendWithResponse(message);
			promise.then(response => {
				if (isSet(response.handle)) {
					let index = desiredObservations.findIndex(o => o.handle === response.handle);
					if (index >= 0)
						desiredObservations.splice(index, 1);
				}
				if (isSet(response.topic)) {
					postHandlers.delete(response.topic);
				}
			}, () => { });
			return promise;
		};

		// Sends an unobserve request to the router and waits for the response.
		//
		// topic (string): The topic whose observer existence to stop observing.
		//
		// Returns a queryable Promise resolving to the response message, or rejected with a
		// RemoteError on an error response.
		//
		// Overlapping observe and unobserve requests of the same topic, including the automatic
		// restore after a reconnect, end in an undefined state. Await a request before sending a
		// contradicting one, and change observations after a reconnect only once onConnect was
		// called.
		instance.unobserveExists = function (topic) {
			if (typeof topic !== "string" || topic.trim() === "")
				throw new Error("Missing topic.");
			if (topic.match(/[*?[{]/))
				throw new Error("Topic must not be a pattern for existence observers.");

			let message = {
				action: actionUnobserve,
				existsTopic: topic
			};

			let promise = sendWithResponse(message);
			promise.then(response => {
				desiredExistenceObservations.delete(topic);
				existHandlers.delete(topic);
			}, () => { });
			return promise;
		};

		// Sends a post request to the router and waits for the response.
		//
		// topic (string): The topic to post to.
		// data (any): The data to post to the topic.
		// options (object): An object with the following optional properties:
		// - time: The time of the data.
		// - self (bool): Specifies whether the data shall also be posted back to the sender if it
		//   is observing the topic.
		// - single (bool): Specifies whether the data shall only be sent to a single observer with
		//   the highest priority and latest time of registration.
		// - user (string): The user name to exclusively send the data to.
		// - anonymous (bool): Specifies whether the sender's user name shall be omitted when
		//   forwarding the data to an observer.
		// - confirm (bool): Specifies whether the sender requests a confirmation from each
		//   observer.
		// - timeout (int): The maximum time, in seconds, to wait for a confirmation by an
		//   observer. If elapsed without a received response from an observer, the response from
		//   the observer will not be awaited anymore and this post request will return. There will
		//   be an error response for each timed out observer. The other responses received from
		//   observers in time are also provided.
		// - progress (function): A progress handler that will be called for each progress message
		//   sent by a called observer. If unset, incoming progress messages will be ignored.
		//
		// Returns a queryable and abortable Promise resolving to the response message with result
		// data, or rejected with a RemoteError on an error response. When aborted, an abort request
		// will be sent to the router to tell the observers to abort their work. This will not
		// reject the returned Promise. The Promise is only completed with the actual responses from
		// all observers. This is a cooperative abort scheme and the observers have to send their
		// final response on abortion.
		instance.post = function (topic, data, options) {
			if (options?.progress && typeof options?.progress !== "function")
				throw new Error("Progress handler must be a function if set.");

			let message = {
				action: actionPost,
				topic: topic
			};
			if (isSet(data)) message.data = data;
			if (isSet(options?.time)) message.time = serializeDate(options.time);
			if (isSet(options?.self)) message.self = !!options.self;
			if (isSet(options?.single)) message.single = !!options.single;
			if (isSet(options?.user)) message.user = options.user + "";
			if (isSet(options?.anonymous)) message.anonymous = !!options.anonymous;
			if (isSet(options?.confirm)) message.confirm = !!options.confirm;
			if (isSet(options?.timeout)) message.timeout = +options.timeout;

			if (options?.progress) {
				msgCounter++;
				message.id = msgCounter;
				progressHandlers.set(message.id, options.progress);
			}

			let promise = sendWithResponse(message, onAbort);

			if (options?.progress) {
				promise.finally(() => {
					progressHandlers.delete(message.id);
				});
			}

			return promise;

			function onAbort() {
				let abortMessage = {
					action: actionAbort,
					postId: message.id
				};
				sendWithoutResponse(abortMessage);
			}
		};

		// ========== Private functions ==========

		// Reports an event to the diagnostic callback.
		//
		// name (string): The event name.
		// detail (object): Additional data about the event. Optional.
		function diagnostic(name, detail) {
			try {
				instance.onDiagnostic?.(name, detail);
			}
			catch (error) {
				console.error(error);
			}
		}

		// Returns the name of the current WebSocket ready state.
		function getSocketStateName() {
			switch (webSocket?.readyState) {
				case WebSocket.CONNECTING: return "connecting";
				case WebSocket.OPEN: return "open";
				case WebSocket.CLOSING: return "closing";
				case WebSocket.CLOSED: return "closed";
				default: return "none";
			}
		}

		function closeInternal(closeWebSocket) {
			postHandlers.clear();
			existHandlers.clear();
			clearTimeout(connectTimeout);
			clearTimeout(watchdogSendTimeout);
			clearTimeout(watchdogReceiveTimeout);
			watchdogSendInterval = 0;
			watchdogReceiveInterval = 0;

			if (closeWebSocket) {
				if (webSocket.readyState === WebSocket.CONNECTING ||
					webSocket.readyState === WebSocket.OPEN)
					webSocket.close();
			}
		}

		// Sends a message to the router and returns a Promise resolving to the response message.
		function sendWithResponse(message, onAbort) {
			if (!instance.isConnected)
				throw new Error("The client is not connected.");

			if (!isSet(message.id)) {
				msgCounter++;
				message.id = msgCounter;
			}
			let d = serializeMessage(message);
			send(d);
			logMessages && logMessage(true, message);

			let promise = makePromise(onAbort);
			awaitedResponses.set(msgCounter, promise);
			return promise;
		}

		// Sends a message to the router without waiting for a response.
		function sendWithoutResponse(message) {
			if (!instance.isConnected)
				throw new Error("The client is not connected.");

			delete message.id;
			let d = serializeMessage(message);
			send(d);
			logMessages && logMessage(true, message);
		}

		function send(data) {
			if (sendBuffer.length + data.length > sendBufferMaxSize) {
				// New data would exceed the buffer size: send buffer now
				sendBufferedData();
			}
			if (data.length > sendBufferMaxSize) {
				// New data would never fit in the buffer size (also implies previous condition):
				// send message immediately
				webSocket.send(data);
				updateWatchdogSendTimer();
			}
			else {
				// Add to buffer and reschedule sending
				sendBuffer += data;
				let now = Date.now();
				if (!sendBufferStartTime)
					sendBufferStartTime = now;
				let alreadyWaitedMs = now - sendBufferStartTime;
				let delayTime = Math.min(sendBufferWaitMs, sendBufferMaxWaitMs - alreadyWaitedMs);
				if (delayTime < 0)
					delayTime = 0;
				clearTimeout(sendTimeout);
				sendTimeout = setTimeout(sendBufferedData, delayTime);
			}
		}

		function sendBufferedData() {
			if (sendBuffer.length > 0) {
				webSocket.send(sendBuffer);
				updateWatchdogSendTimer();
				sendBuffer = "";
				sendBufferStartTime = null;
				clearTimeout(sendTimeout);
			}
		}

		// Called when the WebSocket connection is opened.
		function onWebSocketOpen(event) {
			everConnected = true;
			lastConnectTime = performance.now();
			diagnostic("open", { afterMs: Math.round(lastConnectTime - connectStartTime) });
			// We don't need to wait for this event for anything else because we're not sending
			// anything before we've received the server handshake, and that is also done through an
			// event (the "message" event).
		}

		// Called when the WebSocket receives a message.
		async function onWebSocketMessage(event) {
			if (!isHandshakeComplete) {
				handshakeStep++;
				if (handshakeStep === 1) {
					//logMessages && console.debug("Received raw handshake:", getString(event.data));
					let receivedHandshakeData = deserializeHandshake(event.data);
					logMessages && console.debug("Received handshake:", receivedHandshakeData);
					let sentHandshakeData = processHandshake(receivedHandshakeData);
					logMessages && console.debug("Sending handshake:", sentHandshakeData);
					let d = serializeHandshake(sentHandshakeData);
					//logMessages && console.debug("Sending raw handshake:", d);
					webSocket.send(d);
				}
				else {
					let confirmation = getString(event.data).trim();
					logMessages && console.debug("Received handshake confirmation:", confirmation);
					if (confirmation === "OK") {
						isHandshakeComplete = true;
						onConnected();
					}
					else {
						console.error("Negative handshake confirmation:", confirmation);
						webSocket.close();
					}
				}
				return;
			}

			updateWatchdogReceiveTimer();
			let isFirstMessageInFrame = true;
			recvBuffer += getString(event.data);
			while (true) {
				let length = getMessageLength(recvBuffer);
				if (length <= 0) {
					// No complete message received. Do again and receive some more.
					return;
				}

				// A complete message was received
				let msgData = recvBuffer.substring(0, length);
				recvBuffer = recvBuffer.substring(length);
				await processCompleteMessage(msgData, isFirstMessageInFrame);
				isFirstMessageInFrame = false;
			}
		}

		async function processCompleteMessage(msgData, isFirstMessageInFrame) {
			let message;
			try {
				message = deserializeMessage(msgData);
				logMessages && logMessage(false, message, isFirstMessageInFrame);
			}
			catch (error) {
				instance.onError?.({ error: error });
				let response = { error: "parseError" };
				let d = serializeMessage(response);
				send(d);
				sendBufferedData();
				logMessages && logMessage(true, response);
				webSocket.close();
				return;
			}

			if (isSet(message.action)) {
				// Request
				let response = await processRequest(message);
				if (isSet(message.id) && response) {
					response.id = message.id;
					let d = serializeMessage(response);
					send(d);
					logMessages && logMessage(true, response);
				}
			}
			else if (isSet(message.error) && isSet(message.id)) {
				// Error response
				let promise = awaitedResponses.get(message.id);
				if (promise) {
					promise.reject(new RemoteError(message.error, message.errorMessage));
					awaitedResponses.delete(message.id);
				}
				else {
					// Unawaited response
				}
			}
			else if (isSet(message.error)) {
				// Error notification
				console.error(message);
			}
			else if (isSet(message.id)) {
				// Response
				let promise = awaitedResponses.get(message.id);
				if (promise) {
					promise.resolve(message);
					awaitedResponses.delete(message.id);
				}
				else {
					// Unawaited response
				}
			}
			else {
				// Unusable
			}
		}

		// Called when the WebSocket is closed or the connection failed.
		function onWebSocketClose(event) {
			processClosedConnection({
				code: event.code,
				reason: event.reason,
				wasClean: event.wasClean,
				event: event,
				reconnecting: desiredConnection
			});
		}

		// Detaches the event handlers from the current WebSocket and closes it if it is still open.
		//
		// Must be called before another WebSocket is created. A detached socket must not report
		// anything anymore because all handlers work on the state of the current connection.
		function detachWebSocket() {
			if (!webSocket)
				return;
			webSocket.onopen = null;
			webSocket.onmessage = null;
			webSocket.onclose = null;
			webSocket.onerror = null;
			if (webSocket.readyState === WebSocket.CONNECTING ||
				webSocket.readyState === WebSocket.OPEN)
				webSocket.close();
		}

		// Discards a connection that is known to be unusable and starts the reconnect.
		//
		// The WebSocket may never report a connection that was lost while the browser had suspended
		// the page, so the close needs to be simulated here.
		function dropConnection() {
			detachWebSocket();
			processClosedConnection({
				code: 0,
				reason: "Connection lost",
				wasClean: false,
				reconnecting: desiredConnection
			});
		}

		// Processes the closed connection and starts the reconnect if one is desired.
		//
		// eventData (object): The data to pass to the onClose callback.
		function processClosedConnection(eventData) {
			isHandshakeComplete = false;
			handshakeStep = 0;
			diagnostic("close", {
				code: eventData.code,
				reason: eventData.reason,
				bySocket: !!eventData.event
			});
			instance.onClose?.(eventData);
			closeInternal(false);

			// Inform all requests waiting for a response that they will not get it anymore
			awaitedResponses.forEach(promise => promise.reject(new Error("Connection closed.")));
			awaitedResponses.clear();
			abortControllers.clear();
			progressHandlers.clear();

			if (desiredConnection) {
				if (!reconnectSuspended) {
					let oneTimeDelay = 0;
					let wasLongConnection =
						performance.now() - lastConnectTime >= reconnectResetAfterConnectionDurationMs;
					if (!isReconnecting && wasLongConnection) {
						reconnectDelay = reconnectMinDelayMs;
						oneTimeDelay = reconnectInitDelayMs;
					}
					else {
						let factor = reconnectDelayFactor;
						// Add a small random jitter to the delay factor to avoid many clients
						// reconnecting synchronously all at once after a router outage:
						// factor := factor^(1…1.5)
						factor = Math.pow(factor, Math.random() / 2 + 1);
						reconnectDelay = Math.min(Math.round(reconnectDelay * factor), reconnectMaxDelayMs);
					}
					isReconnecting = everConnected;
					diagnostic("reconnectScheduled", { delayMs: reconnectDelay + oneTimeDelay });
					reconnectTimeout = setTimeout(() => {
						if (desiredConnection) {
							if (!reconnectSuspended) {
								instance.connect(desiredUri, true);
							}
							else {
								isReconnecting = false;
								reconnectPending = true;
								diagnostic("reconnectPending", { at: "delayElapsed" });
							}
						}
						else {
							forgetConnect();
						}
					}, reconnectDelay + oneTimeDelay);
				}
				else {
					reconnectPending = true;
					diagnostic("reconnectPending", { at: "close" });
				}
			}
			else {
				forgetConnect();
			}
		}

		function forgetConnect() {
			desiredObservations.length = 0;
			desiredExistenceObservations.clear();
			if (connectPromise) {
				connectPromise.reject(new Error("Connection closed."));
				connectPromise = undefined;
			}
		}

		// Called when the WebSocket raises an error event.
		function onWebSocketError(event) {
			// No interesting event properties
			// Don't forward this error while reconnecting is in progress. It's a regular message
			// without any useful content for the script.
			diagnostic("error");
			if (!isReconnecting)
				instance.onError?.({ fromWebSocket: true, event: event });
		}

		// Called after successful complete handshake.
		async function onConnected() {
			clearTimeout(connectTimeout);
			diagnostic("handshake", { afterMs: Math.round(performance.now() - connectStartTime) });
			let wasReconnecting = isReconnecting;
			isReconnecting = false;
			let eventData = { reconnected: wasReconnecting };
			if (wasReconnecting) {
				restoreWatchdog();
				eventData.restored = await restoreObservations();
			}
			instance.onConnect?.(eventData);
			if (connectPromise) {
				connectPromise.resolve();
				connectPromise = undefined;
			}
		}

		// Restores the watchdog interval after a reconnect.
		async function restoreWatchdog() {
			if (desiredWatchdogSendInterval > 0) {
				try {
					await instance.watchdog(desiredWatchdogSendInterval);
				}
				catch (error) {
					console.error("Watchdog could not be restored after a client reconnect.", error);
				}
			}
		}

		// Restores all observations after a reconnect.
		//
		// Returns true if all observations are successful or there were none, false if some failed.
		async function restoreObservations() {
			// The router counts the handles per connection, so a handle of an earlier connection can
			// belong to another observation on the current one.
			desiredObservations.forEach(o => {
				o.handle = undefined;
			});
			let observations = desiredObservations.concat([...desiredExistenceObservations.values()]);
			let results = await Promise.all(observations.map(restoreObservation));
			return results.every(isRestored => isRestored);
		}

		// Sends the observe request of a desired observation again after a reconnect.
		//
		// An observation stays desired when its restore fails for any other reason than an error
		// response of the router, e.g. because the connection dropped again, so that the next
		// reconnect restores it.
		//
		// observation (object): The desired observation.
		//
		// Returns true if the observation was restored, false if not.
		async function restoreObservation(observation) {
			try {
				if (!observation.existence) {
					let startTime = observation.relativeStart ?
						Date.now() - observation.relativeStart :
						null;
					let endTime = isSet(observation.relativeEnd) ?
						Date.now() - observation.relativeEnd :
						null;
					let response = await instance.observe(observation.topic, {
						startTime: startTime,
						endTime: endTime,
						startCount: observation.startCount,
						endCount: observation.endCount,
						priority: observation.priority,
						exclusive: observation.exclusive,
						requireAuth: observation.requireAuth,
						autoRestore: false,
						handler: observation.handler
					});
					if (isSet(response.handle))
						setDesiredObservation(observation, response.handle);
				}
				else {
					await instance.observeExists(observation.topic, {
						autoRestore: false,
						handler: observation.handler
					});
				}
				return true;
			}
			catch (error) {
				if (error instanceof RemoteError) {
					removeDesiredObservation(observation);
					console.warn(
						`Router rejected the restore of the observation of topic "${observation.topic}", it is no longer restored.`,
						error);
				}
				else {
					console.error(
						`Observation of topic "${observation.topic}" could not be restored after a client reconnect.`,
						error);
				}
				return false;
			}
		}

		// Removes a desired observation, unless an existence observation has been replaced by a newer
		// one of its topic in the meantime.
		//
		// observation (object): The desired observation.
		function removeDesiredObservation(observation) {
			if (!observation.existence) {
				let index = desiredObservations.indexOf(observation);
				if (index >= 0)
					desiredObservations.splice(index, 1);
			}
			else if (desiredExistenceObservations.get(observation.topic) === observation) {
				desiredExistenceObservations.delete(observation.topic);
			}
		}

		// Keeps an observation for the restore after a reconnect under its handle on the current
		// connection, in place of any other observation with the same handle.
		//
		// observation (object): The observation, new or restored.
		// handle (int): The handle that the router has returned for the observation.
		function setDesiredObservation(observation, handle) {
			for (let index = desiredObservations.length - 1; index >= 0; index--) {
				let other = desiredObservations[index];
				if (other !== observation && other.handle === handle)
					desiredObservations.splice(index, 1);
			}
			observation.handle = handle;
			if (!desiredObservations.includes(observation))
				desiredObservations.push(observation);
		}

		function updateWatchdogSendTimer() {
			clearTimeout(watchdogSendTimeout);
			if (watchdogSendInterval > 0) {
				// Set send timer to half of the timeout, with some jitter
				let div = 2 + (Math.random() - 0.5) / 10;
				watchdogSendTimeout = setTimeout(() => {
					try {
						sendWithoutResponse({});
					}
					catch {
						// Nothing we can do. The connection was either already closed, or it will be
						// dropped by the other side if no data was sent within the watchdog interval.
					}
				}, watchdogSendInterval * 1000 / div);
			}
		}

		function updateWatchdogReceiveTimer() {
			clearTimeout(watchdogReceiveTimeout);
			if (watchdogReceiveInterval > 0) {
				watchdogReceiveTimeout = setTimeout(() => {
					try {
						sendWithoutResponse({ error: "watchdog", errorMessage: "Watchdog timeout, disconnecting." });
					}
					catch {
						// Nothing we can do. The connection was either already closed, or it will be
						// dropped by the other side if no data was sent within the watchdog interval.
					}
					// Not through the socket: it may not report the close of an already dead
					// connection, and then nothing would ever reconnect
					diagnostic("watchdogTimeout");
					dropConnection();
				}, watchdogReceiveInterval * 1000);
			}
		}

		// Creates and returns a Promise instance that can be resolved, rejected and queried externally.
		//
		// onAbort: A function that is called when the extra abort() method of the returned
		//   Promise is called. This function is called with the promise as parameter and should
		//   also resolve or reject that promise.
		// TODO: Remove the abortable Promise concept and use the standard AbortSignal as a separate parameter
		// TODO: Also remove the queryable Promise concept and do it differently where needed at all, saves a lot of compressed code
		//
		// The returned Promise has extra properties and methods:
		// - isPending: Gets a value indicating whether the Promise is not resolved or rejected.
		// - isResolved: Gets a value indicating whether the Promise is resolved.
		// - isRejected: Gets a value indicating whether the Promise is rejected.
		// - isAborted: Gets a value indicating whether the abort() method has been called.
		// - canAbort: Gets a value indicating whether the Promise can be aborted.
		// - result: Gets the value that resolved the Promise.
		// - error: Gets the error that rejected the Promise.
		// - resolve(value): Resolves the Promise with the specified value.
		// - reject(error): Rejects the Promise with the specified error.
		// - abort(): Aborts the Promise by calling the function passed in onAbort.
		//
		// Note that only the returned promise has these additional properties. They will disappear
		// on the next promise returned from calling then() or await. If you need to use these
		// properties, make sure to preserve exactly the promise instance you obtained from this
		// function and not any new promise derived from it.
		function makePromise(onAbort) {
			let promiseResolve, promiseReject;
			let promise = new Promise((resolve, reject) => {
				promiseResolve = resolve;
				promiseReject = reject;
			});
			promise.resolve = promiseResolve;
			promise.reject = promiseReject;

			let isPending = true, isResolved = false, isRejected = false, isAborted = false;
			let finalResult, finalError;
			// Add continuation handlers to track the state of the promise
			promise.then(
				value => {
					isPending = false;
					isResolved = true;
					finalResult = value;
					return value;
				},
				error => {
					isPending = false;
					isRejected = true;
					finalError = error;
					//throw error;
					// NOTE: Not throwing the error will cause the rejection to be ignored when not
					// caught. The first 'await' on this promise restores the behaviour, though, and
					// any uncaught rejection will be logged as error to the console. Throwing the
					// error here explicitly will *always* cause an error log message, even if a
					// subsequently awaited promise has a catch handler. So to not annoy users of
					// this library, and since promises made with this function are usually awaited
					// already somewhere in this class, it's not thrown.
					// NOTE: As a consequence, any promise returned by this function can safely be
					// rejected without using a catch handler.
				}
			);
			promise.abort = () => {
				if (typeof onAbort !== "function")
					throw new Error("This Promise is not abortable.");
				isAborted = true;
				return onAbort(promise);
			};
			let addProperty = (name, getter) => Object.defineProperty(promise, name, { get: getter });
			addProperty("isPending", () => isPending);
			addProperty("isResolved", () => isResolved);
			addProperty("isRejected", () => isRejected);
			addProperty("isAborted", () => isAborted);
			addProperty("canAbort", () => typeof onAbort === "function");
			addProperty("result", () => finalResult);
			addProperty("error", () => finalError);
			return promise;
		}

		function logMessage(send, message, isFirstMessageInFrame) {
			let isResponse = !message.action && isSet(message.id);
			let prefix = "RMP " +
				"%c" + (send ? "send" : (isFirstMessageInFrame ? "recv" : "…rcv")) + "%c: " +
				(isResponse ^ send ? "c" : "s") + (isSet(message.id) ? message.id : "-");
			let args = [];
			if (message.action) {
				switch (message.action) {
					case actionObserve:
						args.push(`${prefix}, Req: ${message.action} ${(isSet(message.existsTopic) ? "exists " + message.existsTopic : message.topic)}`);
						break;
					case actionUnobserve:
						args.push(`${prefix}, Req: ${message.action} ${(isSet(message.existsTopic) ? "exists " + message.existsTopic : isSet(message.handle) ? "#" + message.handle : message.topic)}`);
						// NOTE: We'd log the unobserved topic for the specified handle, but it's not always recorded initially
						break;
					case actionPost:
						if (isSet(message.exists)) {
							args.push(`${prefix}, Req: ${message.action} ${message.topic} exists:`);
							args.push(message.exists);
						}
						else {
							let text = `${prefix}, Req: ${message.action} ${message.topic}:`;
							let data = logConvertPostData(message.data, message.topic);
							if (Array.isArray(data) && data.length >= 1 && data.every(item => typeof item === "string")) {
								args.push(text + " " + data.shift());
								data.forEach(d => args.push(d));
							}
							else {
								args.push(text);
								args.push(data);
							}
							if (message.time)
								args.push(getLogTime(parseDate(message.time)));
						}
						break;
					case actionInit:
						args.push(`${prefix}, Req: ${message.action} ${message.topic}`);
						args.push(message.items);
						break;
					case actionAbort:
						args.push(`${prefix}, Req: ${message.action} ${message.postId}`);
						break;
					case actionWatchdog:
						args.push(`${prefix}, Req: ${message.action} ${message.interval}s`);
						break;
					default:
						args.push(`${prefix}, Req: ${message.action}`);
						break;
				}
			}
			else if (isSet(message.data)) {
				args.push(`${prefix}, Data:`);
				args.push(message.data);
			}
			else if (isSet(message.handle)) {
				args.push(`${prefix}, Handle:`);
				args.push(message.handle);
				if (isSet(message.added))
					args.push(message.added ? "added" : "not added");
				if (isSet(message.removed))
					args.push(message.removed ? "removed" : "not removed");
			}
			else if (message.error) {
				args.push(`${prefix}, Error: ${message.error}, ${message.errorMessage}`);
			}
			else if (isSet(message.id)) {
				args.push(`${prefix}, Ack w/o data`);
			}
			else {
				args.push(`${prefix}, Empty message`);
			}

			// for recv: "text-decoration: overline underline;" (needs to know first AND last message)
			args.splice(1, 0, `color: ${send ? "light-dark(#d00000, #ff7070)" : "light-dark(#00b000, #00e000)"};`);
			args.splice(2, 0, "color: unset;");

			if (logRawMessages) {
				args.push("\n   ");
				args.push(message);
			}
			console.debug.apply(console, args);
		}

		function getLogTime(time) {
			if (!time)
				return "(no time)";
			if (window.TimeFormat) {
				// From dashboard data manager: logFormatTime()
				let format = new TimeFormat("yyyy-MM-dd HH:mm:ss.fff K");
				return "(" + format(time).replace(/([+-][0-9]+):00$/, "$1") + ")";
			}
			return "(" + time.toISOString() + ")";
		}

		function logConvertPostData(data, topic) {
			for (let i = 0; i < logPostDataConverters.length; i++) {
				let result = logPostDataConverters[i](data, topic);
				if (result !== undefined)
					return result;
			}
			return data;
		}

		function isSet(value) {
			return value !== undefined && value !== null;
		}

		// Converts a binary WebSocket message to a string with UTF-8 encoding.
		function getString(data) {
			if (data instanceof ArrayBuffer) {
				data = new TextDecoder().decode(data);
			}
			return data;
		}

		// Parses a Date value from a string, UNIX timestamp number, or JavaScript timestamp number.
		function parseDate(value) {
			if (value instanceof Date) {
				return value;
			}
			if (typeof value === "string") {
				return new Date(value);
			}
			if (typeof value === "number") {
				if (value < 500000000)   // 5E8: 15.8 years in seconds, 5.8 days in milliseconds
					return new Date(Date.now() - value * 1000);
				else if (value < 5000000000)   // 5E9: 158 years in seconds, 57.8 days in milliseconds
					return new Date(value * 1000);
				else
					return new Date(value);
			}
		}

		function serializeDate(date) {
			if (date instanceof Date) {
				return date.getTime();
			}
			if (typeof date === "string") {
				return new Date(date).getTime();
			}
			if (typeof date === "number") {
				return date;
			}
		}

		// ========== Serialization functions ==========

		function serializeHandshake(data) {
			let str = "RoutedMessagingProtocol";
			Object.keys(data).forEach(key => str += `;${key}=${data[key]}`);
			str += "\n";
			return str;
		}

		function deserializeHandshake(data) {
			let sections = getString(data).split(";");
			if (sections[0] !== "RoutedMessagingProtocol") return undefined;
			data = {};
			for (let i = 1; i < sections.length; i++) {
				let index = sections[i].indexOf("=");
				let key, value = "";
				if (index !== -1) {
					key = sections[i].substring(0, index).trim();
					value = sections[i].substring(index + 1).trim();
				}
				else {
					key = sections[i].trim();
				}
				if (key !== "")
					data[key] = value;
			}
			return data;
		}

		function serializeMessage(message) {
			return JSON.stringify(message);
		}

		function deserializeMessage(data) {
			return JSON.parse(getString(data));
		}

		function getMessageLength(data) {
			let stack = [];
			for (let i = 0; i < data.length; i++) {
				let top = stack.length > 0 ? stack[stack.length - 1] : "";
				let c = data[i];
				switch (c) {
					case "{":
						if (top !== "\"" && top !== "'" && top !== "\\") {
							stack.push("{");   // begin object
						}
						break;
					case "}":
						if (top === "{") {
							stack.pop();   // end object
							if (stack.length === 0)
								return i + 1;   // complete object
						}
						break;
					case "[":
						if (top !== "\"" && top !== "'" && top !== "\\") {
							stack.push("[");   // begin array
						}
						break;
					case "]":
						if (top === "[") {
							stack.pop();   // end array
							if (stack.length === 0)
								return i + 1;   // complete array
						}
						break;
					case "\"":
						if (top === "\"") {
							stack.pop();   // end string
							if (stack.length === 0)
								return i + 1;   // complete string
						}
						else if (top === "\\") {
							stack.pop();   // end escape sequence
						}
						else if (top !== "'") {
							stack.push("\"");   // begin string
						}
						break;
					case "'":
						if (top === "'") {
							stack.pop();   // end string
							if (stack.length === 0)
								return i + 1;   // complete string
						}
						else if (top === "\\") {
							stack.pop();   // end escape sequence
						}
						else if (top !== "\"") {
							stack.push("'");   // begin string
						}
						break;
					case "\\":
						if (top === "\"" || top === "'") {
							stack.push("\\");   // begin escape sequence
						}
						else if (top === "\\") {
							stack.pop();   // end escape sequence
						}
						break;
					default:
						if (top === "\\") {
							stack.pop();   // end escape sequence
						}
						break;
				}
			}
			// No complete object or array found
			return -1;
		}

		// ========== Message handlers ==========

		function processHandshake(receivedData) {
			if (!receivedData.version?.split(",").some(v => v.trim() === "2")) {
				console.error("Handshake failed, required protocol version not offered by router.");
				closeInternal(true);
				return;
			}
			if (!receivedData.serialization?.split(",").some(s => s.trim() === "json")) {
				console.error("Handshake failed, required protocol serialization not offered by router.");
				closeInternal(true);
				return;
			}

			// Select best match between options offered by router and supported by this client
			let sentHandshakeData = {
				version: "2",
				serialization: "json",
				implementation: "JavaScript"
			};
			if (receivedData.authenticationMethods) {
				let authData = instance.authenticateHandler?.({ methods: receivedData.authenticationMethods.split(",") });
				if (authData && typeof authData === "object") {
					let base64Keys = ["userName", "password", "authToken"];
					// Unicode-safe Base64 encoding: https://web.dev/articles/base64-encoding?hl=en
					let stringToBase64 = str => btoa(String.fromCodePoint(...new TextEncoder().encode(str)));
					let base64ToString = base64 => new TextDecoder().decode(Uint8Array.from(atob(base64), b => b.codePointAt(0)));
					Object.keys(authData)
						.forEach(key => sentHandshakeData[key] =
							base64Keys.includes(key) ? stringToBase64(authData[key]) : authData[key]);
				}
			}
			return sentHandshakeData;
		}

		async function processRequest(message) {
			switch (message.action) {
				case actionWatchdog:
					if (!isSet(message.interval) || message.interval < 0)
						return { error: "invalidData", errorMessage: "Interval must be at least 0." };

					watchdogReceiveInterval = message.interval;
					updateWatchdogReceiveTimer();
					break;

				case actionPost:
					if (typeof message.topic !== "string" || message.topic.trim() === "")
						return { error: "invalidData", errorMessage: "Missing topic." };
					if (message.topic.match(/[*?[{]/))
						return { error: "invalidData", errorMessage: "Topic must not be a pattern." };

					let postItem = !isSet(message.exists) ?
						{
							topic: message.topic,
							data: message.data,
							time: parseDate(message.time) ?? new Date(),
							self: !!message.self,
							confirm: !!message.confirm
						} :
						{
							topic: message.topic,
							exists: message.exists
						};
					return await callPostHandler(message.id, message.topic, postItem);

				case actionAbort:
					if (!isSet(message.postId))
						return { error: "invalidData", errorMessage: "Missing post ID." };

					let abortController = abortControllers.get(message.postId);
					abortController?.abort(new RemoteError("aborted", "Aborted on request."));
					break;

				case actionProgress:
					if (!isSet(message.postId))
						return { error: "invalidData", errorMessage: "Missing post ID." };

					let progress = progressHandlers.get(message.postId);
					progress?.(message);
					break;

				case actionInit:
					if (typeof message.topic !== "string" || message.topic.trim() === "")
						return { error: "invalidData", errorMessage: "Missing topic." };
					if (message.topic.match(/[*?[{]/))
						return { error: "invalidData", errorMessage: "Topic must not be a pattern." };

					let postItems = message.items.map(item => ({
						topic: message.topic,
						data: item.data,
						time: parseDate(item.time) ?? new Date()
					}));
					return await callPostHandler(null, message.topic, postItems);

				default:
					return { error: "notFound", errorMessage: `Action "${message.action}" not implemented.` };
			}
		}

		async function callPostHandler(id, topic, itemOrItems) {
			let abortController = new AbortController();
			try {
				if (id) {
					abortControllers.set(id, abortController);
				}

				let reportProgress = value => {
					let progressMessage = {
						action: actionProgress,
						postId: id,
						data: value
					};
					sendWithoutResponse(progressMessage);
				};
				let result;
				let handler = (isSet(itemOrItems.exists) ? existHandlers : postHandlers).get(topic);
				if (handler) {
					result = handler(topic, itemOrItems, abortController.signal, reportProgress);
				}
				else {
					result = instance.onPost?.(topic, itemOrItems, abortController.signal, reportProgress);
				}
				if (typeof result?.then === "function")
					result = await result;
				if (isSet(result))
					return { data: result };
				return {};
			}
			catch (error) {
				if (error instanceof RemoteError) {
					return { error: error.error, errorMessage: error.errorMessage };
				}
				return { error: "internalError", errorMessage: error.message };
			}
			finally {
				if (id) {
					abortControllers.delete(id);
				}
			}
		}
	}

	// An error that the remote side reported in an error response. A handler that throws it answers
	// the request with its error code and message.
	class RemoteError extends Error {
		// Creates an error with an RMP error code and message.
		//
		// error (string): The error code, e.g. "invalidData" or "notFound".
		// errorMessage (string): The error message. Optional.
		constructor(error, errorMessage) {
			super(`[${error}] ${errorMessage ?? ""}`.trimEnd());
			this.error = error;
			this.errorMessage = errorMessage;
		}
	}

	// Object to export
	return { RmpClient, RemoteError };
}));
