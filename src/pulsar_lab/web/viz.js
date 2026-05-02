document.addEventListener("DOMContentLoaded", () => {
  const container = document.getElementById("viz-container");

  const nodes = {};

  const cyrb53 = (str, seed = 0) => {
    let h1 = 0xdeadbeef ^ seed, h2 = 0x41c6ce57 ^ seed;
    for (let i = 0, ch; i < str.length; i++) {
        ch = str.charCodeAt(i);
        h1 = Math.imul(h1 ^ ch, 2654435761);
        h2 = Math.imul(h2 ^ ch, 1597334677);
    }
    h1 = Math.imul(h1 ^ (h1>>>16), 2246822507) ^ Math.imul(h2 ^ (h2>>>13), 3266489909);
    h2 = Math.imul(h2 ^ (h2>>>16), 2246822507) ^ Math.imul(h1 ^ (h1>>>13), 3266489909);
    return 4294967296 * (2097151 & h2) + (h1>>>0);
  };

  class AdaptiveKeyPartitioner {
    constructor() {
      this.windowSize = 500;
      this.minMessagesForAdaptation = 10;
      this.hotKeyThreshold = 0.20;
      this.maxShards = 8;
      this.window = [];
    }

    _hotRatio(baseKey) {
      if (this.window.length === 0) return 0;
      const count = this.window.filter(k => k === baseKey).length;
      return count / this.window.length;
    }

    _shardCount(ratio) {
      if (ratio < this.hotKeyThreshold) return 1;
      const normalized = Math.min(1.0, ratio / 0.95);
      return Math.max(2, Math.min(this.maxShards, Math.round(1 + normalized * (this.maxShards - 1))));
    }

    _stableShard(baseKey, eventId, shardCount) {
      const hashVal = cyrb53(`${baseKey}:${eventId}`);
      return hashVal % shardCount;
    }

    chooseKey(baseKey, eventId) {
      this.window.push(baseKey);
      if (this.window.length > this.windowSize) {
        this.window.shift();
      }

      const ratio = this._hotRatio(baseKey);

      if (this.window.length < this.minMessagesForAdaptation) {
        return { chosenKey: baseKey, isHot: false, shardCount: 1 };
      }

      const shardCount = this._shardCount(ratio);
      if (shardCount === 1) {
        return { chosenKey: baseKey, isHot: false, shardCount: 1 };
      }

      const shard = this._stableShard(baseKey, eventId, shardCount);
      return { chosenKey: `${baseKey}#hot-${shard}`, isHot: true, shardCount: shardCount };
    }
  }

  let partitioner = new AdaptiveKeyPartitioner();

  // Initialize Layout
  function initLayout() {
    container.innerHTML = `
      <div class="viz-control-panel" style="flex-wrap: wrap; justify-content: center;">
        <button class="btn start" id="btn-json">Emit JSON</button>
        <button class="btn viz" id="btn-typed">Emit Typed (Strict)</button>
        <button class="btn fail" style="background:var(--fail);color:#fff;border:none" id="btn-capstone-hot">Burst (Unprotected)</button>
        <button class="btn run" style="background:var(--ok);color:#000;border:none" id="btn-capstone-adapt">Burst (Adaptive Partitioner)</button>
        <button class="btn ghost" id="btn-clear">Reset</button>
      </div>
    `;

    partitioner = new AdaptiveKeyPartitioner();

    // 3 Producers
    nodes.prodJson = createNode("prod-json", "JSON\nProducer", 10, 20);
    nodes.prodTyped = createNode("prod-typed", "Typed Schema\nProducer", 10, 50);
    nodes.prodCapstone = createNode("prod-capstone", "Capstone\nProducer", 10, 80);
    
    // 1 Broker with 2 Topics inside
    nodes.broker = createNode("broker", "Pulsar Broker\n(Local Standalone)", 45, 50);
    
    // Add topic sub-regions
    const topicOrders = document.createElement("div");
    topicOrders.className = "viz-node topic";
    topicOrders.innerHTML = "<b>Topic:</b> orders<br><span style='font-size:10px;color:#94a3b8'>Partitions: 4</span>";
    nodes.broker.appendChild(topicOrders);
    nodes.topicOrders = topicOrders; // logical ref

    const topicTyped = document.createElement("div");
    topicTyped.className = "viz-node topic";
    topicTyped.innerHTML = "<b>Topic:</b> orders-typed<br><span style='font-size:10px;color:#94a3b8'>Strict Schema</span>";
    topicTyped.style.marginTop = "60px";
    nodes.broker.appendChild(topicTyped);
    nodes.topicTyped = topicTyped; // logical ref
    
    // 3 Consumers
    nodes.consJsonA = createNode("cons-json", "JSON Consumer A\n(Shared Sub)", 85, 15);
    nodes.consJsonB = createNode("cons-json", "JSON Consumer B\n(Shared Sub)", 85, 45);
    nodes.consTyped = createNode("cons-typed", "Typed Consumer\n(Exclusive Sub)", 85, 80);

    // Bind events
    document.getElementById("btn-json").addEventListener("click", () => emitJson());
    document.getElementById("btn-typed").addEventListener("click", () => emitTyped());
    document.getElementById("btn-capstone-hot").addEventListener("click", () => emitCapstone(false));
    document.getElementById("btn-capstone-adapt").addEventListener("click", () => emitCapstone(true));
    document.getElementById("btn-clear").addEventListener("click", initLayout);
  }

  function createNode(type, text, leftPct, topPct) {
    const el = document.createElement("div");
    el.className = `viz-node ${type}`;
    el.innerText = text;
    el.style.left = `${leftPct}%`;
    el.style.top = `${topPct}%`;
    el.style.transform = "translate(-50%, -50%)";
    container.appendChild(el);
    return el;
  }

  // Strict Routing: JSON -> orders -> Consumer A or B (Load Balanced)
  function emitJson() {
    const prod = nodes.prodJson;
    const topic = nodes.topicOrders;
    const color = "blue";
    
    const baseKey = `customer-${Math.floor(Math.random() * 100)}`;
    const consumerIndex = cyrb53(baseKey) % 2;
    const targetConsumer = consumerIndex === 0 ? nodes.consJsonA : nodes.consJsonB;

    animateMessage(prod, topic, color, () => {
      setTimeout(() => {
        animateMessage(topic, targetConsumer, color, () => {});
      }, 300);
    });
  }

  // Strict Routing: Typed -> orders-typed -> Typed Consumer
  function emitTyped() {
    const prod = nodes.prodTyped;
    const topic = nodes.topicTyped;
    const color = "purple";
    
    animateMessage(prod, topic, color, () => {
      setTimeout(() => {
        animateMessage(topic, nodes.consTyped, color, () => {});
      }, 300);
    });
  }

  // High Volume Burst: Capstone -> orders -> triggers real backend partitioner logic
  function emitCapstone(adaptiveEnabled) {
    const count = 100; // Increased to 100 to show dramatic load balancing after the 10th message
    const interval = 40;
    
    // The hot key representing the massive surge
    const baseKey = "store-celebrity";
    
    for (let i = 0; i < count; i++) {
      setTimeout(() => {
        const prod = nodes.prodCapstone;
        const topic = nodes.topicOrders;
        const color = adaptiveEnabled ? "green" : "red";
        
        const eventId = `evt-${Math.floor(Math.random() * 1000000)}`;

        let chosenKey = baseKey;
        if (adaptiveEnabled) {
          // Execute the actual Python ported algorithm
          const decision = partitioner.chooseKey(baseKey, eventId);
          chosenKey = decision.chosenKey;
        }

        // Standard Pulsar key-based routing hash modulo 2
        // Unprotected: "store-celebrity" always hashes to the same partition (Consumer B)
        // Adaptive: After message 40, chosenKey becomes "store-celebrity#hot-0" or "store-celebrity#hot-1", hashing to different partitions!
        const consumerIndex = cyrb53(chosenKey) % 2;
        const targetConsumer = consumerIndex === 0 ? nodes.consJsonA : nodes.consJsonB;

        animateMessage(prod, topic, color, () => {
          setTimeout(() => {
            animateMessage(topic, targetConsumer, color, () => {});
          }, 300 + Math.random() * 200);
        });
      }, i * interval);
    }
  }

  function animateMessage(fromEl, toEl, colorClass, onComplete) {
    const msg = document.createElement("div");
    msg.className = `viz-message ${colorClass}`;
    container.appendChild(msg);

    const fromRect = fromEl.getBoundingClientRect();
    const toRect = toEl.getBoundingClientRect();
    const containerRect = container.getBoundingClientRect();

    const startX = fromRect.left + fromRect.width / 2 - containerRect.left;
    const startY = fromRect.top + fromRect.height / 2 - containerRect.top;
    
    const endX = toRect.left + toRect.width / 2 - containerRect.left;
    const endY = toRect.top + toRect.height / 2 - containerRect.top;

    // Set initial position
    msg.style.left = `${startX}px`;
    msg.style.top = `${startY}px`;

    // Force reflow
    void msg.offsetWidth;

    // Animate
    msg.style.left = `${endX}px`;
    msg.style.top = `${endY}px`;

    setTimeout(() => {
      msg.remove();
      if(onComplete) onComplete();
    }, 900);
  }

  initLayout();
});
