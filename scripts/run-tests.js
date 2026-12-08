import { spawnSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';

const dockerCheck = spawnSync('docker', ['info'], {
  stdio: 'ignore',
  windowsHide: true,
});
const dockerAvailable = dockerCheck.status === 0;

if (dockerAvailable) {
  process.env.RUN_INTEGRATION_TESTS = '1';
} else {
  process.env.RUN_INTEGRATION_TESTS = '0';
  const reason = dockerCheck.error?.message ?? 'Docker daemon is unreachable';
  console.warn(
    `Docker is unavailable (${reason}); skipping Testcontainers integration suite.`,
  );
}

const jestPath = fileURLToPath(
  new URL('../node_modules/jest/bin/jest.js', import.meta.url),
);
const jest = spawnSync(
  process.execPath,
  ['--experimental-vm-modules', jestPath, ...process.argv.slice(2)],
  {
    stdio: 'inherit',
    env: process.env,
    windowsHide: true,
  },
);

if (jest.error) {
  console.error('Failed to launch Jest:', jest.error);
  process.exitCode = 1;
} else if (jest.signal) {
  console.error(`Jest was terminated by ${jest.signal}`);
  process.exitCode = 1;
} else {
  process.exitCode = jest.status ?? 1;
}
