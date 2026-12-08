import { execFileSync } from 'node:child_process';

describe('configuration', () => {
  it('requires a JWT secret with at least 32 characters', () => {
    for (const secret of [undefined, 'x'.repeat(31)]) {
      const env = { ...process.env };
      if (secret === undefined) delete env.JWT_SECRET;
      else env.JWT_SECRET = secret;

      expect(() =>
        execFileSync(
          process.execPath,
          ['--import', 'tsx', '--input-type=module', '-e', "import('./src/config.ts')"],
          { cwd: process.cwd(), env, stdio: 'pipe' },
        ),
      ).toThrow();
    }
  });
});
