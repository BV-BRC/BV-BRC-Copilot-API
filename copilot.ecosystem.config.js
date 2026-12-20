// pm2 config for the alpha production Copilot gateway (host elm, account svcbvbrc).
// COPILOT_HOME is the deployment directory: BV-BRC-Copilot-API/, bvbrc-agents/,
// bvbrc-mcp/ and logs/ live there. The orchestrator's entry is in
// bvbrc-agents/deploy/bvbrc-alpha/ecosystem.config.js.
//
// The gateway reads config.json and mongodb_config.json from its own folder
// (both gitignored; start from config.example.json / mongodb_config.example.json).
// pm2 reads this file only when an app is started: after a change,
// `pm2 delete copilot-gateway` and start it again, then `pm2 save`.
const H = process.env.COPILOT_HOME || '/disks/p3/copilot-alpha';

module.exports = {
  apps: [{
    name: 'copilot-gateway',
    script: `${H}/BV-BRC-Copilot-API/bin/launch-copilot`,
    cwd: `${H}/BV-BRC-Copilot-API`,
    // One process: the SSE push registry and the Bull workflow monitor are
    // per-process, so cluster mode or more instances would split them.
    exec_mode: 'fork',
    instances: 1,
    autorestart: true,
    max_restarts: 10,
    restart_delay: 5000,
    // Let in-flight chat turns save their partial answer on a restart.
    kill_timeout: 15000,
    env: { NODE_ENV: 'production' },
    out_file: `${H}/logs/copilot-gateway.out.log`,
    error_file: `${H}/logs/copilot-gateway.err.log`,
    time: true,
  }],
};
