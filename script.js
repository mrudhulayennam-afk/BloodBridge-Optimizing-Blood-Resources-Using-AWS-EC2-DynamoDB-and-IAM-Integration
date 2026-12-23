/* BloodBridge by Cloud Titans — Shared Frontend Utilities & Validation */

const BloodBridge = (() => {
  const esc = (str) => {
    if (str === null || str === undefined) return '';
    return String(str)
      .replace(/&/g, '&amp;')
      .replace(/</g, '&lt;')
      .replace(/>/g, '&gt;')
      .replace(/"/g, '&quot;')
      .replace(/'/g, '&#39;');
  };

  async function api(url, options = {}) {
    const config = {
      headers: { 'Content-Type': 'application/json', ...(options.headers || {}) },
      ...options,
    };
    const res = await fetch(url, config);
    let data = {};
    try {
      data = await res.json();
    } catch (_err) {
      data = {};
    }
    if (!res.ok) {
      throw new Error(data.error || `Request failed (${res.status}). Please check your input and try again.`);
    }
    return data;
  }

  function toast(message, type = 'success') {
    let container = document.getElementById('toast-container');
    if (!container) {
      container = document.createElement('div');
      container.id = 'toast-container';
      document.body.appendChild(container);
    }
    const el = document.createElement('div');
    el.className = `toast ${type}`;
    const symbol = type === 'error' ? '!' : type === 'warning' ? '▲' : type === 'info' ? 'i' : '✓';
    el.innerHTML = `<span style="font-weight:800;">${symbol}</span><div>${esc(message)}</div>`;
    container.appendChild(el);
    setTimeout(() => {
      el.style.opacity = '0';
      el.style.transform = 'translateX(20px)';
      el.style.transition = 'all 0.25s ease';
      setTimeout(() => el.remove(), 260);
    }, 4200);
  }

  function showFeedback(target, message, type = 'success') {
    const el = typeof target === 'string' ? document.getElementById(target) : target;
    if (!el) return;
    if (!message) {
      el.innerHTML = '';
      return;
    }
    const prefix = type === 'error' ? 'Error: ' : type === 'warning' ? 'Notice: ' : type === 'success' ? 'Success: ' : '';
    el.innerHTML = `
      <div class="inline-feedback ${esc(type)}" role="${type === 'error' ? 'alert' : 'status'}">
        <div><strong>${prefix}</strong>${esc(message)}</div>
        <button type="button" class="feedback-close" aria-label="Dismiss message" onclick="this.parentElement.remove()">&times;</button>
      </div>
    `;
  }

  function clearFormErrors(form) {
    if (!form) return;
    form.querySelectorAll('.is-invalid').forEach((f) => {
      f.classList.remove('is-invalid');
      f.removeAttribute('aria-invalid');
    });
    form.querySelectorAll('.field-error').forEach((e) => e.remove());
  }

  function setFieldError(field, message) {
    if (!field) return;
    field.classList.add('is-invalid');
    field.setAttribute('aria-invalid', 'true');
    const existing = field.parentElement.querySelector('.field-error');
    if (existing) existing.remove();
    const msg = document.createElement('span');
    msg.className = 'field-error';
    msg.textContent = message;
    field.parentElement.appendChild(msg);
  }

  function validateForm(form, feedbackTargetId = null) {
    if (!form) return true;
    clearFormErrors(form);
    if (feedbackTargetId) showFeedback(feedbackTargetId, '', 'info');

    const fields = Array.from(form.querySelectorAll('input, select, textarea'));
    let firstInvalid = null;
    let errorCount = 0;

    fields.forEach((field) => {
      if (field.disabled || field.type === 'hidden' || field.type === 'checkbox') return;
      // Skip fields inside hidden wrappers
      if (field.offsetParent === null) return;

      const labelEl = field.id ? form.querySelector(`label[for="${field.id}"]`) : null;
      const label = (labelEl ? labelEl.textContent : field.name || 'This field').replace('*', '').trim();
      const raw = (field.value || '').trim();

      let err = '';
      if (field.hasAttribute('required') && !raw) {
        err = `${label} is required.`;
      } else if (raw) {
        if (field.type === 'email' && !/^[^@\s]+@[^@\s]+\.[^@\s]+$/.test(raw)) {
          err = 'Please enter a valid email address (e.g., name@hospital.org).';
        } else if (field.type === 'tel' && !/^[+\d][\d\s\-()]{6,}$/.test(raw)) {
          err = 'Please enter a valid phone number (at least 7 digits).';
        } else if (field.hasAttribute('minlength') && raw.length < Number(field.getAttribute('minlength'))) {
          err = `${label} must be at least ${field.getAttribute('minlength')} characters.`;
        } else if (field.type === 'number') {
          const num = Number(raw);
          const min = field.hasAttribute('min') ? Number(field.getAttribute('min')) : null;
          const max = field.hasAttribute('max') ? Number(field.getAttribute('max')) : null;
          if (Number.isNaN(num)) {
            err = `${label} must be a valid number.`;
          } else if (min !== null && num < min) {
            err = `${label} must be at least ${min}.`;
          } else if (max !== null && num > max) {
            err = `${label} cannot exceed ${max}.`;
          }
        }
      }

      if (err) {
        setFieldError(field, err);
        errorCount += 1;
        if (!firstInvalid) firstInvalid = field;
      }
    });

    if (errorCount > 0) {
      if (feedbackTargetId) {
        showFeedback(
          feedbackTargetId,
          `Please fix ${errorCount} highlighted field${errorCount === 1 ? '' : 's'} before submitting.`,
          'error',
        );
      }
      if (firstInvalid) firstInvalid.focus();
      return false;
    }
    return true;
  }

  function openModal(id) {
    const modal = document.getElementById(id);
    if (modal) {
      modal.classList.add('open');
      const form = modal.querySelector('form');
      if (form) clearFormErrors(form);
    }
  }

  function closeModal(id) {
    const modal = document.getElementById(id);
    if (modal) modal.classList.remove('open');
  }

  function formatDateTime(iso) {
    if (!iso) return '—';
    const d = new Date(iso);
    if (Number.isNaN(d.getTime())) return iso;
    return d.toLocaleString(undefined, {
      month: 'short', day: 'numeric', hour: '2-digit', minute: '2-digit',
    });
  }

  function formatDate(str) {
    if (!str) return 'Never';
    const d = new Date(str.length === 10 ? `${str}T00:00:00` : str);
    if (Number.isNaN(d.getTime())) return str;
    return d.toLocaleDateString(undefined, { year: 'numeric', month: 'short', day: 'numeric' });
  }

  function statusBadge(status) {
    const s = String(status || '').toLowerCase();
    const clsMap = {
      critical: 'badge-critical',
      rejected: 'badge-rejected',
      expired: 'badge-expired',
      deferred: 'badge-deferred',
      urgent: 'badge-urgent',
      pending: 'badge-pending',
      low: 'badge-low',
      reserved: 'badge-reserved',
      scheduled: 'badge-scheduled',
      healthy: 'badge-healthy',
      available: 'badge-available',
      fulfilled: 'badge-fulfilled',
      completed: 'badge-completed',
      verified: 'badge-verified',
      delivered: 'badge-delivered',
      approved: 'badge-approved',
      standard: 'badge-standard',
      dispatched: 'badge-dispatched',
      cancelled: 'badge-cancelled',
      unavailable: 'badge-unavailable',
      simulated: 'badge-simulated',
    };
    const cls = clsMap[s] || 'badge-neutral';
    return `<span class="badge ${cls}">${esc(s || 'unknown')}</span>`;
  }

  function renderBloodTiles(containerId, groupsList, maxScale = 12) {
    const el = document.getElementById(containerId);
    if (!el || !Array.isArray(groupsList)) return;
    if (!groupsList.length) {
      el.innerHTML = '<div class="empty-state" style="grid-column:1/-1;"><strong>No matching blood groups</strong>Try changing the filter.</div>';
      return;
    }
    el.innerHTML = groupsList.map((g) => {
      const pct = Math.min(100, Math.round((g.available_units / maxScale) * 100));
      const status = g.status || 'healthy';
      return `
        <div class="blood-tile ${esc(status)}">
          <span class="bg-badge">${esc(g.blood_group)}</span>
          <div class="units-num">${g.available_units}</div>
          <div class="units-label">unit${g.available_units === 1 ? '' : 's'} ready</div>
          <div style="margin-top:6px;">${statusBadge(status)}</div>
          <div class="meter ${esc(status)}"><span style="width:${pct}%"></span></div>
        </div>
      `;
    }).join('');
  }

  function drawInventoryChart(canvasId, groupsList) {
    const canvas = document.getElementById(canvasId);
    if (!canvas || !Array.isArray(groupsList)) return;
    const dpr = window.devicePixelRatio || 1;
    const rect = canvas.getBoundingClientRect();
    const width = Math.max(280, rect.width || canvas.parentElement.clientWidth || 600);
    const height = 240;
    canvas.width = width * dpr;
    canvas.height = height * dpr;
    canvas.style.width = `${width}px`;
    canvas.style.height = `${height}px`;

    const ctx = canvas.getContext('2d');
    ctx.scale(dpr, dpr);
    ctx.clearRect(0, 0, width, height);

    const pad = { top: 20, right: 14, bottom: 38, left: 34 };
    const chartW = width - pad.left - pad.right;
    const chartH = height - pad.top - pad.bottom;

    const maxVal = Math.max(10, ...groupsList.map((g) => g.available_units + (g.reserved_units || 0)));
    const steps = 4;

    ctx.font = '600 11px Plus Jakarta Sans, system-ui, sans-serif';
    ctx.textAlign = 'right';
    for (let i = 0; i <= steps; i++) {
      const y = pad.top + chartH - (chartH / steps) * i;
      const val = Math.round((maxVal / steps) * i);
      ctx.strokeStyle = '#dce6f1';
      ctx.lineWidth = 1;
      ctx.beginPath();
      ctx.moveTo(pad.left, y);
      ctx.lineTo(width - pad.right, y);
      ctx.stroke();
      ctx.fillStyle = '#647b96';
      ctx.fillText(String(val), pad.left - 8, y + 4);
    }

    const slotW = chartW / groupsList.length;
    const barW = Math.min(44, Math.max(14, slotW - 12));

    groupsList.forEach((g, idx) => {
      const x = pad.left + idx * slotW + (slotW - barW) / 2;
      const availH = (g.available_units / maxVal) * chartH;
      const resH = ((g.reserved_units || 0) / maxVal) * chartH;
      const color = g.status === 'critical' ? '#c81e3a' : g.status === 'low' ? '#d97706' : '#0b63ce';

      const yAvail = pad.top + chartH - availH;
      ctx.fillStyle = color;
      roundRect(ctx, x, yAvail, barW, availH, 6);
      ctx.fill();

      if (resH > 0) {
        const yRes = yAvail - resH - 2;
        ctx.fillStyle = '#94a3b8';
        roundRect(ctx, x, yRes, barW, Math.max(3, resH), 4);
        ctx.fill();
      }

      ctx.fillStyle = '#0b2545';
      ctx.textAlign = 'center';
      ctx.font = '700 11px JetBrains Mono, monospace';
      ctx.fillText(String(g.available_units), x + barW / 2, Math.max(12, yAvail - resH - 6));

      ctx.fillStyle = '#334e6e';
      ctx.font = '800 11px JetBrains Mono, monospace';
      ctx.fillText(g.blood_group, x + barW / 2, height - 14);
    });
  }

  function roundRect(ctx, x, y, w, h, r) {
    if (h <= 0) return;
    const radius = Math.min(r, h / 2, w / 2);
    ctx.beginPath();
    ctx.moveTo(x + radius, y);
    ctx.lineTo(x + w - radius, y);
    ctx.quadraticCurveTo(x + w, y, x + w, y + radius);
    ctx.lineTo(x + w, y + h);
    ctx.lineTo(x, y + h);
    ctx.lineTo(x, y + radius);
    ctx.quadraticCurveTo(x, y, x + radius, y);
    ctx.closePath();
  }

  // Clear field errors live as user edits
  document.addEventListener('input', (e) => {
    const field = e.target;
    if (field.classList && field.classList.contains('is-invalid')) {
      field.classList.remove('is-invalid');
      field.removeAttribute('aria-invalid');
      const err = field.parentElement?.querySelector('.field-error');
      if (err) err.remove();
    }
  });

  document.addEventListener('change', (e) => {
    const field = e.target;
    if (field.classList && field.classList.contains('is-invalid')) {
      field.classList.remove('is-invalid');
      field.removeAttribute('aria-invalid');
      const err = field.parentElement?.querySelector('.field-error');
      if (err) err.remove();
    }
  });

  // Global modal close handlers
  document.addEventListener('click', (e) => {
    if (e.target.classList.contains('modal-backdrop')) {
      e.target.classList.remove('open');
    }
    const closeBtn = e.target.closest('[data-close-modal]');
    if (closeBtn) {
      closeModal(closeBtn.getAttribute('data-close-modal'));
    }
  });

  document.addEventListener('keydown', (e) => {
    if (e.key === 'Escape') {
      document.querySelectorAll('.modal-backdrop.open').forEach((m) => m.classList.remove('open'));
      const links = document.getElementById('nav-links');
      if (links) links.classList.remove('open');
    }
  });

  document.addEventListener('DOMContentLoaded', () => {
    const toggle = document.getElementById('nav-toggle');
    const links = document.getElementById('nav-links');
    if (toggle && links) {
      toggle.addEventListener('click', (e) => {
        e.stopPropagation();
        const isOpen = links.classList.toggle('open');
        toggle.setAttribute('aria-expanded', String(isOpen));
      });
      links.querySelectorAll('a').forEach((a) => {
        a.addEventListener('click', () => {
          links.classList.remove('open');
          toggle.setAttribute('aria-expanded', 'false');
        });
      });
      document.addEventListener('click', (e) => {
        if (!links.contains(e.target) && !toggle.contains(e.target)) {
          links.classList.remove('open');
          toggle.setAttribute('aria-expanded', 'false');
        }
      });
    }
  });

  return {
    esc,
    api,
    toast,
    showFeedback,
    validateForm,
    clearFormErrors,
    setFieldError,
    openModal,
    closeModal,
    formatDateTime,
    formatDate,
    statusBadge,
    renderBloodTiles,
    drawInventoryChart,
  };
})();
