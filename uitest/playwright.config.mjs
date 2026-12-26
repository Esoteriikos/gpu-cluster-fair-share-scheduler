import { defineConfig } from '@playwright/test';

// The tests use the machine's Chrome and the real command, without flags: the
// replay the README shows.
export default defineConfig({
  testDir: '.',
  timeout: 60_000,
  workers: 1,
  reporter: 'list',
  use: { baseURL: 'http://127.0.0.1:18080', channel: 'chrome', viewport: { width: 1280, height: 800 }, trace: 'retain-on-failure' },
  webServer: {
    command: 'go run ./cmd/gpusched ui --port 18080',
    cwd: '..',
    url: 'http://127.0.0.1:18080/',
    timeout: 180_000,
    reuseExistingServer: true,
  },
});
