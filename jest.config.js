export default {
  preset: 'ts-jest/presets/default-esm',
  testEnvironment: 'node',
  extensionsToTreatAsEsm: ['.ts'],
  moduleNameMapper: {
    '^(\\.{1,2}/.*)\\.js$': '$1',
  },
  testMatch: ['<rootDir>/tests/**/*.test.ts'],
  setupFiles: ['<rootDir>/tests/setup.ts'],
  collectCoverageFrom: [
    'src/lib/**/*.ts',
    'src/worker/**/*.ts',
    '!src/worker/main.ts',
  ],
  coverageThreshold: {
    './src/lib/backoff.ts': {
      branches: 70,
      functions: 100,
      lines: 80,
      statements: 80,
    },
    './src/lib/signing.ts': {
      branches: 60,
      functions: 80,
      lines: 80,
      statements: 80,
    },
  },
  transform: {
    '^.+\\.tsx?$': [
      'ts-jest',
      {
        useESM: true,
        tsconfig: 'tsconfig.json',
      },
    ],
  },
};
