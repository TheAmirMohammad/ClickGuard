# What Counts as an Impression and Why It's Harder Than It Sounds

**Author:** Amir Mohammad  
**Topic:** Ad-Tech Telemetry, Viewability Standards, and Anti-Fraud Architecture

---

## 1. The Programmatic Illusion of an "Impression"

To engineers outside digital advertising, an ad impression sounds trivially simple: *a user saw an ad, so you log an event.* 

In high-volume distributed ad exchanges, however, "showing an ad" is not a single atomic event. It is a multi-stage, asynchronous distributed state machine spanning real-time auctions, Content Delivery Networks (CDNs), sandboxed browser DOMs, and mobile operating system runtimes. 

At each transition in this lifecycle, the definition of an "impression" shifts—and with that shift comes hundreds of millions of dollars in billing discrepancy, attribution disputes, and adversarial fraud exploitation.

```
┌──────────────┐     ┌──────────────┐     ┌──────────────┐     ┌──────────────┐
│  Ad Request  │ ──► │  Win Notice  │ ──► │   Rendered   │ ──► │   Viewable   │
│  (Auction)   │     │  (Exchange)  │     │ (DOM Loaded) │     │ (MRC Standard│
└──────────────┘     └──────────────┘     └──────────────┘     └──────────────┘
  Network Bid         SSP Clears Bid       Creative Painted     50% pixels visible
  (No ad shown)       (Asset requested)    (May be off-screen)  >= 1 continuous sec
```

Let's dissect each stage from a systems and protocol perspective:

### Stage 1: The Ad Request (Bid Request)
An ad slot on a web page or mobile app triggers an OpenRTB bid request to an ad exchange or Supply-Side Platform (SSP). This simply means a placement exists and is open for bids. No ad has been selected, loaded, or displayed. Counting this as an impression is fraudulent or grossly incompetent.

### Stage 2: The Win Notice / Ad Delivered (`nurl`)
The Demand-Side Platform (DSP) wins the auction at a cleared price (e.g., $1.50 CPM). The exchange emits a win notification (`nurl`). The ad markup (HTML/JavaScript/VPAID) is returned to the client. At this point, the ad assets have not yet arrived at the user's device, let alone rendered.

### Stage 3: The Rendered Impression (`burl`)
The client browser or mobile WebView executes the ad tag, fetches the creative assets (images, video stream, HTML5 bundle), and paints the pixels into a DOM element. The ad container fires a billing beacon (`burl`). 

For decades, the ad-tech industry billed advertisers on **rendered impressions**. However, rendering an ad does not mean a human ever saw it. The ad could be rendered 5,000 pixels below the fold, hidden behind an overlapping modal, or loaded inside a background tab.

### Stage 4: The Viewable Impression (The MRC / IAB Standard)
To address the disconnect between rendering and human visibility, the Media Rating Council (MRC) and the Interactive Advertising Bureau (IAB) established the **Viewable Impression Standard**:

| Media Type | MRC Viewability Threshold |
| :--- | :--- |
| **Display Ads** | At least **50% of the physical pixels** of the creative must be in an active, non-occluded browser viewport for at least **1 continuous second**. |
| **Large Display (>= 242,500 px)** | At least **30% of pixels** in view for at least **1 continuous second**. |
| **Video Ads** | At least **50% of pixels** in view for at least **2 continuous seconds** of video playback. |

While conceptually straightforward, enforcing the MRC standard at scale in untrusted browser sandboxes is extraordinarily difficult.

---

## 2. Technical Engineering Challenges in Viewability Measurement

Measuring whether 50% of an ad's pixels are visible for 1 second requires solving several complex browser runtime limitations.

### A. The Cross-Domain Iframe Sandbox Barrier
For security, ad creatives are almost universally served inside sandboxed `<iframe>` elements hosted on third-party ad server domains (e.g., `ads.network.com` embedded inside `publisher.com`).

Under the browser **Same-Origin Policy (SOP)**:
- JavaScript running inside the ad iframe **cannot** inspect the parent page's DOM hierarchy (`window.parent.document` throws a `SecurityError: Blocked a frame with origin...`).
- The iframe cannot directly query `window.scrollY`, parent container positions, or calculate whether it is occluded by overlapping parent elements.

#### Solution: The Intersection Observer API
Modern viewability measurement relies on the browser's native `IntersectionObserver` API configured with ancestor crossing:

```javascript
// Inside the measurement SDK embedded with the ad creative
const adContainer = document.getElementById("ad-container");

const observer = new IntersectionObserver((entries) => {
    entries.forEach(entry => {
        const ratio = entry.intersectionRatio; // Fraction of ad visible (0.0 to 1.0)
        const isIntersecting = entry.isIntersecting;

        if (isIntersecting && ratio >= 0.50) {
            startViewabilityTimer();
        } else {
            resetViewabilityTimer();
        }
    });
}, {
    threshold: [0.0, 0.25, 0.50, 0.75, 1.0],
    // Cross-origin iframes automatically observe relative to the top-level viewport
});

observer.observe(adContainer);
```

### B. Viewport Focus, Tab Visibility, and Power Throttling
An ad might be positioned at the top of a webpage, but if the user has switched to another tab, minimized the browser window, or locked their phone screen, the pixels are not visible to human eyes.

The measurement SDK must hook into the Page Visibility API:
```javascript
let viewableStartTime = null;

function handleVisibilityChange() {
    if (document.hidden || document.visibilityState !== "visible") {
        // Tab backgrounded or screen locked -> halt timer immediately
        cancelViewabilityTimer();
    }
}

document.addEventListener("visibilitychange", handleVisibilityChange);
window.addEventListener("blur", () => {
    // Window lost focus
    checkWindowFocus();
});
```

Furthermore, modern Chromium and WebKit runtimes intentionally throttle timer intervals (`setTimeout`, `setInterval`) to once per minute in background tabs to conserve battery. SDKs that rely on naive polling intervals rather than high-resolution performance timers (`performance.now()`) will record corrupt or delayed viewability durations.

---

## 3. How Fraudulent Apps Exploit Background Rendering

Because rendered impressions and ad requests carry monetary value, ad fraudsters build automated architectures specifically designed to simulate ad delivery without human interaction.

```
┌─────────────────────────────────────────────────────────────┐
│                 Mobile Device Screen                        │
│                                                             │
│   Visible App: "Casual Flashlight Tool"                     │
│   ┌─────────────────────────────────────────────────────┐   │
│   │ [ Toggle Flashlight ]                               │   │
│   └─────────────────────────────────────────────────────┘   │
│                                                             │
│ - - - - - - - - - - - - - - - - - - - - - - - - - - - - - - │
│                 HIDDEN BACKGROUND WEBVIEWS                  │
│                                                             │
│   WebView 1: Frame Size 0x0 px (Pixel Stuffed)              │
│   [ Ad 1: Auto-refreshing every 10s ]                       │
│                                                             │
│   WebView 2: Z-Index Stack (20 Layered Ads)                 │
│   [ Ad 20 (Top) ] [ Ad 19 ] ... [ Ad 1 (Bottom) ]           │
│                                                             │
│   Background Service: Android WakeLock                      │
│   [ Loading video ads off-screen while phone is charging ]  │
└─────────────────────────────────────────────────────────────┘
```

### Attack Vector 1: Pixel Stuffing
The publisher or app embeds an `<iframe>` sized to `1x1` pixel or `0x0` pixels with `opacity: 0` or `position: absolute; left: -9999px;`. The ad exchange delivers a full-sized 300x250 or 728x90 premium ad inside this invisible frame. The creative renders, fetches all tracking pixels, and fires billing beacons. Advertisers pay for a premium banner that was physically compressed into a microscopic pixel.

### Attack Vector 2: Ad Stacking (Z-Index Layering)
In an ad container meant for one ad, a publisher stacks 15 to 30 ads directly on top of one another using CSS `z-index: 100`, `z-index: 99`, etc. Only the topmost ad is visible to the user. However, when the user clicks on the visible ad, transparent overlay hooks trigger simultaneous synthetic click events across all 30 underlying stacked ads, generating 30 billable impressions and 30 fraudulent clicks from a single human action.

### Attack Vector 3: Background WebView Farming
Malicious mobile utility apps (e.g., flashlight apps, battery cleaners, barcode scanners) request background runtime permissions (`WAKE_LOCK`). When the phone screen is turned off and the user is asleep, the app instantiates hidden Android WebViews or headless Chrome processes. It continuously cycles programmatic ad auctions, loading and rendering hundreds of video and display ads per hour, burning user cellular data and advertiser budgets.

---

## 4. Designing the Server-Side Anti-Fraud Verification Pipeline

Because client-side measurement code can be reverse-engineered or spoofed, a production ad pipeline cannot simply trust a boolean `is_viewable: true` parameter sent over HTTP.

In **ClickGuard**, we solve this through **Cryptographic Token Binding & Multi-Stage State Matching**:

```
                       INGESTION & STATE CACHE
  Win Event (imp_id)
        │
        ▼
  ┌────────────────────────────────────────────────────────┐
  │  Redis Short-Window State Store                        │
  │  Key: feat:imp:<imp_id>                                │
  │  - Campaign ID, Placement ID, Device ID, IP            │
  │  - Viewable Threshold Token (signed HMAC)              │
  │  - Timestamp (Auction Clearing Time)                   │
  │  - TTL: 3600s                                          │
  └────────────────────────┬───────────────────────────────┘
                           │
  Click Event (clk_id, imp_id, timestamp)
                           ▼
  ┌────────────────────────────────────────────────────────┐
  │  Consumer Enrichment & Verification                    │
  │  1. Check: Does imp_id exist in Redis cache?           │
  │     -> Missing? Flag: RULE_ORPHAN_CLICK                │
  │  2. Check: Time Delta = ClickTime - ImpTime            │
  │     -> Delta < 80ms? Flag: RULE_CLICK_INJECTION        │
  │     -> Delta > 1hr?  Flag: RULE_EXPIRED_ATTRIBUTION    │
  │  3. Check: Device & IP Velocity                        │
  │     -> > 5 clicks/10s? Flag: RULE_DEVICE_VELOCITY      │
  └────────────────────────────────────────────────────────┘
```

1. **Orphan Click Disqualification:** If a click arrives with an `impression_id` that was never recorded as a validated auction win in Redis within the lookback window, the click is instantly flagged with `RULE_ORPHAN_CLICK`.
2. **Click-to-Impression Latency Enforcement:** Humans require at least 250ms–500ms to perceive an ad, identify a call to action, and physically actuate a touchscreen or mouse click. Clicks arriving under 80ms after impression rendering indicate programmatic click injection and are blocked deterministically.
3. **Columnar Aggregation for Discrepancy Audits:** Raw impression counts and viewable impression counts are logged into ClickHouse MergeTree tables with partition keys on `(campaign_id, placement_id, hour)`. If a specific placement ID exhibits a 98% click-through rate with a 2% viewability rate, automated anomaly rules flag the placement for pixel stuffing and disable advertiser budget allocation.

---

## Summary
An impression is not a binary ping—it is a continuum from an auction bid to verified human viewability. Building a resilient ad-fraud pipeline requires treating client telemetry as untrusted input, verifying state transitions across cryptographic tokens, and correlating rendering physics against human cognitive limits.
