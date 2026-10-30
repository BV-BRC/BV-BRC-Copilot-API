// services/modelSelection.js
//
// Which modelList rows this gateway lists, and which one it starts on.
//
// Several Copilot deployments can read the same modelList collection (alpha
// and the older production Copilot share one database). Each gateway names
// its deployment in config.json ("deployment": "alpha"); rows can carry two
// optional fields:
//
//   deployments: ["alpha", ...]  the gateways that list the row. When present
//                                it replaces `active`, so a row can be
//                                active: false (hidden from older readers that
//                                only know `active`) and still listed here.
//   default_for: ["alpha", ...]  the gateways that start on the row. A
//                                gateway no row names falls back to each
//                                row's own is_default.
//
// A row without `deployments` behaves as before: listed when active: true.
// A gateway with no "deployment" in config.json ignores both fields (dev and
// public test): active rows, each row's own is_default.

function deploymentName() {
  try {
    const name = require('../config.json').deployment;
    return typeof name === 'string' && name.trim() ? name.trim() : null;
  } catch (_) {
    return null;
  }
}

function isListed(row, deployment) {
  if (!row) return false;
  if (deployment && Array.isArray(row.deployments)) {
    return row.deployments.includes(deployment);
  }
  return row.active === true;
}

function byPriority(a, b) {
  const pa = Number.isFinite(a.priority) ? a.priority : Infinity;
  const pb = Number.isFinite(b.priority) ? b.priority : Infinity;
  if (pa !== pb) return pa - pb;
  return String(a._id || '').localeCompare(String(b._id || ''));
}

/**
 * The rows this deployment lists, sorted by priority, as copies with
 * `active: true` (the website hides rows sent with active: false) and
 * `is_default` set for this deployment.
 */
function listModels(rows, deployment) {
  const listed = (rows || []).filter((r) => isListed(r, deployment)).sort(byPriority);
  const named = deployment
    ? listed.some((r) => Array.isArray(r.default_for) && r.default_for.includes(deployment))
    : false;
  return listed.map((r) => ({
    ...r,
    active: true,
    is_default: named
      ? Array.isArray(r.default_for) && r.default_for.includes(deployment)
      : r.is_default === true,
  }));
}

/** The row a deployment starts on: its first default, else its first row. */
function defaultModel(listed) {
  return (listed || []).find((r) => r.is_default === true) || (listed || [])[0] || null;
}

module.exports = { deploymentName, isListed, listModels, defaultModel };
