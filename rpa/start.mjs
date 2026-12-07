import { randomBytes } from 'node:crypto';
import { writeFile } from 'node:fs/promises';
import { spawnSync } from 'node:child_process';

if (!process.env.CENTRIFUGO_API_KEY) {
  const envFile = new URL('.env', import.meta.url);
  try {
    const key = randomBytes(32).toString('hex');
    await writeFile(envFile, 'CENTRIFUGO_API_KEY=' + key + '\n', { flag: 'wx', mode: 0o600 });
  } catch (error) {
    if (error.code !== 'EEXIST') throw error;
  }
}

const result = spawnSync('docker', ['compose', 'up', '-d', '--wait'], { stdio: 'inherit' });
if (result.error) throw result.error;
process.exitCode = result.status ?? 1;
