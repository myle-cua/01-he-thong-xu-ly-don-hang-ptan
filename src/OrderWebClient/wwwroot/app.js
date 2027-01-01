const state = {
  orders: [],
  stats: null,
  selectedOrderId: null,
  selectedOrderDetail: null,
  statusFilter: "",
  searchTerm: "",
  events: [],
  hubConnection: null,
  reconnectTimer: null
};

const els = {
  apiStatusPill: document.getElementById("apiStatusPill"),
  apiStatusText: document.getElementById("apiStatusText"),
  signalrStatusPill: document.getElementById("signalrStatusPill"),
  signalrStatusText: document.getElementById("signalrStatusText"),
  kpiTotal: document.getElementById("kpiTotal"),
  kpiPending: document.getElementById("kpiPending"),
  kpiProcessing: document.getElementById("kpiProcessing"),
  kpiCompleted: document.getElementById("kpiCompleted"),
  kpiFailed: document.getElementById("kpiFailed"),
  kpiRevenue: document.getElementById("kpiRevenue"),
  createOrderForm: document.getElementById("createOrderForm"),
  customerName: document.getElementById("customerName"),
  customerEmail: document.getElementById("customerEmail"),
  orderNotes: document.getElementById("orderNotes"),
  simulateFailure: document.getElementById("simulateFailure"),
  itemsContainer: document.getElementById("itemsContainer"),
  addItemBtn: document.getElementById("addItemBtn"),
  presetValidBtn: document.getElementById("presetValidBtn"),
  presetFailBtn: document.getElementById("presetFailBtn"),
  submitOrderBtn: document.getElementById("submitOrderBtn"),
  formFeedback: document.getElementById("formFeedback"),
  refreshOrdersBtn: document.getElementById("refreshOrdersBtn"),
  statusFilterChips: document.getElementById("statusFilterChips"),
  searchInput: document.getElementById("searchInput"),
  ordersTableBody: document.getElementById("ordersTableBody"),
  orderDetailContainer: document.getElementById("orderDetailContainer"),
  reloadDetailBtn: document.getElementById("reloadDetailBtn"),
  signalrFeed: document.getElementById("signalrFeed"),
  clearFeedBtn: document.getElementById("clearFeedBtn"),
  toastContainer: document.getElementById("toastContainer")
};

function escapeHtml(value) {
  return String(value ?? "")
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;")
    .replaceAll("'", "&#39;");
}

function formatMoney(amount) {
  return new Intl.NumberFormat("vi-VN").format(Number(amount || 0)) + " đ";
}

function formatDateTime(iso) {
  if (!iso) return "—";
  return new Date(iso).toLocaleString("vi-VN");
}

function getStatusBadge(status) {
  const safe = escapeHtml(status || "Pending");
  const cls = `status-${safe.toLowerCase()}`;
  return `<span class="status-badge ${cls}">${safe}</span>`;
}

function addItemRow(productName = "", quantity = 1, unitPrice = 0) {
  const row = document.createElement("div");
  row.className = "item-row";
  row.innerHTML = `
    <input type="text" class="item-name" placeholder="Tên sản phẩm" required value="${escapeHtml(productName)}" />
    <input type="number" class="item-qty" min="1" step="1" required value="${Number(quantity) || 1}" title="Số lượng" />
    <input type="number" class="item-price" min="0" step="1000" value="${Number(unitPrice) || 0}" title="Đơn giá" />
    <button type="button" class="btn-danger-icon" title="Xóa dòng">&times;</button>
  `;

  row.querySelector(".btn-danger-icon").addEventListener("click", () => {
    if (els.itemsContainer.children.length > 1) {
      row.remove();
    }
  });

  els.itemsContainer.appendChild(row);
}

function resetItems(items) {
  els.itemsContainer.innerHTML = "";
  for (const item of items) {
    addItemRow(item.productName, item.quantity, item.unitPrice);
  }
}

function setFeedback(message, isError = false) {
  els.formFeedback.textContent = message;
  els.formFeedback.className = `form-feedback ${isError ? "err" : "ok"}`;
}

function setPill(pillEl, textEl, statusClass, text) {
  pillEl.className = `pill ${statusClass}`;
  textEl.textContent = text;
}

function showToast(title, body, variant = "processing") {
  const toast = document.createElement("div");
  toast.className = `toast ${variant}`;
  toast.innerHTML = `<strong>${escapeHtml(title)}</strong><div class="sub-meta" style="margin-top:4px;color:#cbd5e1;">${escapeHtml(body)}</div>`;
  els.toastContainer.appendChild(toast);
  setTimeout(() => toast.remove(), 4500);
}

async function checkApiHealth() {
  try {
    const resp = await fetch("/health");
    if (!resp.ok) throw new Error("Health endpoint failed");
    const data = await resp.json();
    if (data.orderApiReachable) {
      setPill(els.apiStatusPill, els.apiStatusText, "pill-ok", "Order API: Sẵn sàng");
    } else {
      setPill(els.apiStatusPill, els.apiStatusText, "pill-err", "Order API: Mất kết nối");
    }
  } catch {
    setPill(els.apiStatusPill, els.apiStatusText, "pill-err", "Web Gateway: Lỗi");
  }
}

async function loadOrderStats() {
  try {
    const resp = await fetch("/api/orders/stats");
    if (!resp.ok) throw new Error(`HTTP ${resp.status}`);
    state.stats = await resp.json();
    renderKpis();
  } catch {
    state.stats = null;
    renderKpis();
  }
}

async function loadOrders() {
  try {
    const params = new URLSearchParams();
    if (state.statusFilter) params.set("status", state.statusFilter);
    if (state.searchTerm.trim()) params.set("customer", state.searchTerm.trim());
    params.set("limit", "100");

    const resp = await fetch(`/api/orders?${params.toString()}`);
    if (!resp.ok) {
      throw new Error(`HTTP ${resp.status}`);
    }

    state.orders = await resp.json();
    renderOrders();
    renderKpis();
  } catch (err) {
    els.ordersTableBody.innerHTML = `<tr><td colspan="6" class="empty-cell">Không thể tải đơn hàng (${escapeHtml(err.message)}). Kiểm tra Order API.</td></tr>`;
  }
}

async function loadOrderDetail(orderId) {
  state.selectedOrderId = orderId;
  els.reloadDetailBtn.disabled = false;
  renderOrders();

  try {
    const resp = await fetch(`/api/orders/${encodeURIComponent(orderId)}`);
    if (!resp.ok) throw new Error(`HTTP ${resp.status}`);
    state.selectedOrderDetail = await resp.json();
    renderOrderDetail();
  } catch (err) {
    els.orderDetailContainer.innerHTML = `<div class="failure-box">Không tải được chi tiết đơn hàng: ${escapeHtml(err.message)}</div>`;
  }
}

function renderKpis() {
  if (state.stats) {
    els.kpiTotal.textContent = state.stats.totalOrders;
    els.kpiPending.textContent = state.stats.pendingCount;
    els.kpiProcessing.textContent = state.stats.processingCount;
    els.kpiCompleted.textContent = state.stats.completedCount;
    els.kpiFailed.textContent = state.stats.failedCount;
    els.kpiRevenue.textContent = formatMoney(state.stats.completedRevenue);
    return;
  }

  const counts = { Pending: 0, Processing: 0, Completed: 0, Failed: 0 };
  let completedRevenue = 0;
  for (const o of state.orders) {
    if (Object.hasOwn(counts, o.status)) {
      counts[o.status]++;
    }
    if (o.status === "Completed") {
      completedRevenue += Number(o.totalAmount || 0);
    }
  }
  els.kpiTotal.textContent = state.orders.length;
  els.kpiPending.textContent = counts.Pending;
  els.kpiProcessing.textContent = counts.Processing;
  els.kpiCompleted.textContent = counts.Completed;
  els.kpiFailed.textContent = counts.Failed;
  els.kpiRevenue.textContent = formatMoney(completedRevenue);
}

function renderOrders() {
  if (!state.orders.length) {
    els.ordersTableBody.innerHTML = `<tr><td colspan="6" class="empty-cell">Chưa có đơn hàng nào khớp bộ lọc.</td></tr>`;
    return;
  }

  els.ordersTableBody.innerHTML = state.orders.map((order) => {
    const selectedClass = order.id === state.selectedOrderId ? "selected" : "";
    const itemSummary = order.items && order.items.length
      ? order.items.map(i => `${escapeHtml(i.productName)} (x${i.quantity})`).join(", ")
      : "—";

    return `
      <tr class="${selectedClass}" data-order-id="${escapeHtml(order.id)}">
        <td>
          <strong>${escapeHtml(order.orderCode)}</strong>
          <div class="sub-meta">${escapeHtml(order.dispatchStatus)}</div>
        </td>
        <td>
          <div>${escapeHtml(order.customerName)}</div>
          <div class="sub-meta">${escapeHtml(order.customerEmail || "")}</div>
        </td>
        <td>
          <div>${itemSummary}</div>
          <div class="sub-meta">Tổng SL: ${order.totalQuantity}</div>
        </td>
        <td>${formatMoney(order.totalAmount)}</td>
        <td>${getStatusBadge(order.status)}</td>
        <td>${formatDateTime(order.createdAt)}</td>
      </tr>
    `;
  }).join("");

  els.ordersTableBody.querySelectorAll("tr[data-order-id]").forEach((tr) => {
    tr.addEventListener("click", () => loadOrderDetail(tr.dataset.orderId));
  });
}

async function retryOrder(orderId, triggerBtn) {
  if (triggerBtn) triggerBtn.disabled = true;
  try {
    const resp = await fetch(`/api/orders/${encodeURIComponent(orderId)}/retry`, {
      method: "POST"
    });
    const data = await resp.json();
    if (!resp.ok) {
      showToast("Không thể thử lại đơn hàng", data.error || `HTTP ${resp.status}`, "failed");
      return;
    }

    showToast(`${data.orderCode}: Đã gửi xử lý lại`, `Trạng thái mới: ${data.status} (${data.dispatchStatus})`, "processing");
    await Promise.all([loadOrders(), loadOrderStats()]);
    await loadOrderDetail(data.id);
  } catch (err) {
    showToast("Lỗi kết nối khi thử lại đơn hàng", err.message, "failed");
  } finally {
    if (triggerBtn) triggerBtn.disabled = false;
  }
}

function renderOrderDetail() {
  const o = state.selectedOrderDetail;
  if (!o) {
    els.orderDetailContainer.innerHTML = `<div class="detail-empty">Chọn một đơn hàng để xem chi tiết.</div>`;
    return;
  }

  const itemsHtml = (o.items || []).map((item) => `
    <tr>
      <td>${escapeHtml(item.productName)}</td>
      <td>${item.quantity}</td>
      <td>${formatMoney(item.unitPrice)}</td>
      <td>${formatMoney(item.lineTotal)}</td>
    </tr>
  `).join("");

  const historyHtml = (o.statusHistory || []).map((h) => `
    <div class="timeline-item">
      <div>${h.fromStatus ? `${getStatusBadge(h.fromStatus)} &rarr; ` : ""}${getStatusBadge(h.toStatus)}</div>
      <div style="margin-top:4px;">${escapeHtml(h.reason)}</div>
      <div class="sub-meta">${formatDateTime(h.changedAt)} &bull; Correlation: <code>${escapeHtml(h.correlationId)}</code></div>
    </div>
  `).join("");

  const canRetry = o.status === "Failed";
  const failureBlock = o.failureReason || canRetry
    ? `<div class="failure-box">
        ${o.failureReason ? `<div><strong>Lý do thất bại:</strong> ${escapeHtml(o.failureReason)}</div>` : ""}
        ${canRetry ? `<div class="retry-actions">
          <span class="sub-meta" style="color:#fca5a5;">Đưa đơn hàng trở lại trạng thái Pending và gửi lại vào hàng đợi RabbitMQ.</span>
          <button type="button" id="retryOrderBtn" class="btn btn-warning btn-sm">Thử lại xử lý (Retry)</button>
        </div>` : ""}
      </div>`
    : "";

  els.orderDetailContainer.innerHTML = `
    <div class="detail-meta-grid">
      <div class="meta-item"><span>Mã đơn hàng</span><strong>${escapeHtml(o.orderCode)}</strong></div>
      <div class="meta-item"><span>Trạng thái hiện tại</span><div>${getStatusBadge(o.status)}</div></div>
      <div class="meta-item"><span>ID hệ thống</span><strong>${escapeHtml(o.id)}</strong></div>
      <div class="meta-item"><span>Correlation ID</span><strong><code>${escapeHtml(o.correlationId)}</code></strong></div>
      <div class="meta-item"><span>Khách hàng</span><strong>${escapeHtml(o.customerName)}</strong></div>
      <div class="meta-item"><span>Tổng SL / Tổng tiền</span><strong>${o.totalQuantity} sp &bull; ${formatMoney(o.totalAmount)}</strong></div>
      <div class="meta-item"><span>Tạo lúc</span><strong>${formatDateTime(o.createdAt)}</strong></div>
      <div class="meta-item"><span>Hoàn tất lúc</span><strong>${formatDateTime(o.completedAt)}</strong></div>
    </div>
    ${failureBlock}
    <div>
      <div class="detail-section-title">Sản phẩm trong đơn</div>
      <table class="orders-table">
        <thead>
          <tr><th>Sản phẩm</th><th>SL</th><th>Đơn giá</th><th>Thành tiền</th></tr>
        </thead>
        <tbody>${itemsHtml}</tbody>
      </table>
    </div>
    <div>
      <div class="detail-section-title">Lịch sử chuyển trạng thái</div>
      <div class="timeline">${historyHtml}</div>
    </div>
  `;

  const retryBtn = document.getElementById("retryOrderBtn");
  if (retryBtn) {
    retryBtn.addEventListener("click", () => retryOrder(o.id, retryBtn));
  }
}

function renderSignalrFeed() {
  if (!state.events.length) {
    els.signalrFeed.innerHTML = `<div class="feed-empty">Chưa có sự kiện trạng thái mới. Tạo đơn hàng để quan sát luồng Pending &rarr; Processing &rarr; Completed/Failed.</div>`;
    return;
  }

  els.signalrFeed.innerHTML = state.events.map((evt) => `
    <div class="feed-item">
      <div class="feed-item-top">
        <strong>${escapeHtml(evt.orderCode)} &mdash; ${escapeHtml(evt.customerName)}</strong>
        <div>${evt.previousStatus ? `${getStatusBadge(evt.previousStatus)} &rarr; ` : ""}${getStatusBadge(evt.newStatus)}</div>
      </div>
      <div>${escapeHtml(evt.reason)}</div>
      <div class="sub-meta">${formatDateTime(evt.changedAt)} &bull; Correlation: <code>${escapeHtml(evt.correlationId)}</code></div>
    </div>
  `).join("");
}

async function handleStatusChanged(evt) {
  state.events.unshift(evt);
  if (state.events.length > 50) state.events.pop();
  renderSignalrFeed();

  const existing = state.orders.find((o) => o.id === evt.orderId);
  if (existing) {
    existing.status = evt.newStatus;
    existing.failureReason = evt.failureReason;
    existing.updatedAt = evt.changedAt;
    if (evt.newStatus === "Completed" || evt.newStatus === "Failed") {
      existing.completedAt = evt.changedAt;
    }
    renderOrders();
  } else {
    await loadOrders();
  }

  await loadOrderStats();

  if (state.selectedOrderId === evt.orderId) {
    await loadOrderDetail(evt.orderId);
  }

  const variant = evt.newStatus === "Completed"
    ? "completed"
    : evt.newStatus === "Failed"
      ? "failed"
      : "processing";
  showToast(`${evt.orderCode}: ${evt.newStatus}`, evt.reason, variant);
}

async function initSignalR() {
  let hubUrl = "http://localhost:5002/hubs/orders";
  try {
    const cfgResp = await fetch("/api/config");
    if (cfgResp.ok) {
      const cfg = await cfgResp.json();
      if (cfg.notificationHubUrl) hubUrl = cfg.notificationHubUrl;
    }
  } catch {
    // Fallback to default URL
  }

  const connection = new signalR.HubConnectionBuilder()
    .withUrl(hubUrl)
    .withAutomaticReconnect([0, 1500, 3000, 5000, 10000])
    .configureLogging(signalR.LogLevel.Warning)
    .build();

  connection.on("OrderStatusChanged", handleStatusChanged);

  connection.onreconnecting(() => {
    setPill(els.signalrStatusPill, els.signalrStatusText, "pill-warn", "SignalR: Đang kết nối lại...");
  });

  connection.onreconnected(async () => {
    setPill(els.signalrStatusPill, els.signalrStatusText, "pill-ok", "SignalR: Đã kết nối lại");
    await Promise.all([loadOrders(), loadOrderStats()]);
    if (state.selectedOrderId) await loadOrderDetail(state.selectedOrderId);
  });

  connection.onclose(() => {
    setPill(els.signalrStatusPill, els.signalrStatusText, "pill-err", "SignalR: Mất kết nối");
    scheduleManualReconnect(connection);
  });

  state.hubConnection = connection;
  await startSignalR(connection);
}

async function startSignalR(connection) {
  try {
    await connection.start();
    setPill(els.signalrStatusPill, els.signalrStatusText, "pill-ok", "SignalR: Đang hoạt động");
  } catch {
    setPill(els.signalrStatusPill, els.signalrStatusText, "pill-err", "SignalR: Chưa kết nối (đang thử lại)");
    scheduleManualReconnect(connection);
  }
}

function scheduleManualReconnect(connection) {
  if (state.reconnectTimer) return;
  state.reconnectTimer = setTimeout(async () => {
    state.reconnectTimer = null;
    if (connection.state === signalR.HubConnectionState.Disconnected) {
      await startSignalR(connection);
      if (connection.state === signalR.HubConnectionState.Connected) {
        await Promise.all([loadOrders(), loadOrderStats()]);
        if (state.selectedOrderId) await loadOrderDetail(state.selectedOrderId);
      }
    }
  }, 4000);
}

els.addItemBtn.addEventListener("click", () => addItemRow("", 1, 100000));

els.presetValidBtn.addEventListener("click", () => {
  els.customerName.value = "Trần Minh Tuấn";
  els.customerEmail.value = "tuan.tran@example.com";
  els.orderNotes.value = "Giao hàng nhanh trong ngày";
  els.simulateFailure.checked = false;
  resetItems([
    { productName: "Bàn phím cơ Keychron K2", quantity: 1, unitPrice: 1950000 },
    { productName: "Chuột Logitech MX Master 3S", quantity: 2, unitPrice: 2290000 }
  ]);
});

els.presetFailBtn.addEventListener("click", () => {
  els.customerName.value = "Lê Hoàng Nam";
  els.customerEmail.value = "nam.le@example.com";
  els.orderNotes.value = "Đơn kiểm thử nhánh Failed";
  els.simulateFailure.checked = true;
  resetItems([
    { productName: "Card đồ họa RTX 5090 (out-of-stock)", quantity: 1, unitPrice: 45000000 }
  ]);
});

els.createOrderForm.addEventListener("submit", async (e) => {
  e.preventDefault();
  els.formFeedback.className = "form-feedback hidden";

  const items = Array.from(els.itemsContainer.querySelectorAll(".item-row")).map((row) => ({
    productName: row.querySelector(".item-name").value.trim(),
    quantity: Number(row.querySelector(".item-qty").value),
    unitPrice: Number(row.querySelector(".item-price").value || 0)
  }));

  const payload = {
    customerName: els.customerName.value.trim(),
    customerEmail: els.customerEmail.value.trim() || null,
    items,
    simulateFailure: els.simulateFailure.checked,
    notes: els.orderNotes.value.trim() || null
  };

  els.submitOrderBtn.disabled = true;
  try {
    const resp = await fetch("/api/orders", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(payload)
    });

    const data = await resp.json();
    if (!resp.ok) {
      setFeedback(data.error || `Lỗi tạo đơn (HTTP ${resp.status})`, true);
      return;
    }

    setFeedback(`Đã tạo đơn ${data.orderCode} (${data.status}) - ${data.dispatchStatus}.`);
    await Promise.all([loadOrders(), loadOrderStats()]);
    await loadOrderDetail(data.id);
  } catch (err) {
    setFeedback(`Không thể kết nối Order API: ${err.message}`, true);
  } finally {
    els.submitOrderBtn.disabled = false;
  }
});

els.statusFilterChips.querySelectorAll(".chip").forEach((chip) => {
  chip.addEventListener("click", () => {
    els.statusFilterChips.querySelectorAll(".chip").forEach((c) => c.classList.remove("active"));
    chip.classList.add("active");
    state.statusFilter = chip.dataset.status || "";
    loadOrders();
  });
});

let searchDebounce = null;
els.searchInput.addEventListener("input", () => {
  state.searchTerm = els.searchInput.value;
  clearTimeout(searchDebounce);
  searchDebounce = setTimeout(loadOrders, 250);
});

els.refreshOrdersBtn.addEventListener("click", () => {
  loadOrders();
  loadOrderStats();
});
els.reloadDetailBtn.addEventListener("click", () => {
  if (state.selectedOrderId) loadOrderDetail(state.selectedOrderId);
});
els.clearFeedBtn.addEventListener("click", () => {
  state.events = [];
  renderSignalrFeed();
});

// Boot
resetItems([
  { productName: "Laptop Dell XPS 13", quantity: 1, unitPrice: 28500000 },
  { productName: "Chuột không dây Logitech", quantity: 2, unitPrice: 650000 }
]);
checkApiHealth();
setInterval(checkApiHealth, 10000);
loadOrders();
loadOrderStats();
initSignalR();
