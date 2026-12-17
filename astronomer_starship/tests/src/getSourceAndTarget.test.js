import { beforeEach, describe, expect, test, vi } from 'vitest';
import axios from 'axios';
import { getSourceAndTarget } from '../../src/util';

vi.mock('axios', async (importOriginal) => {
  const actual = await importOriginal();
  return { default: { ...actual.default, create: actual.default.create, get: vi.fn() } };
});

const TARGET = 'https://target.example.com';

function disabled(envVar) {
  return Object.assign(new Error('Request failed with status code 404'), {
    response: { status: 404, data: { error: 'off', env_var: envVar } },
  });
}

/** Resolve or reject axios.get depending on whether the URL is the source or the (proxied) target */
function respond({ source, target }) {
  axios.get.mockImplementation((url) => {
    const result = url.includes('/starship/proxy') ? target : source;
    return result instanceof Error ? Promise.reject(result) : Promise.resolve(result);
  });
}

describe('getSourceAndTarget', () => {
  beforeEach(() => {
    axios.get.mockReset();
  });

  test('returns both responses', async () => {
    respond({ source: { data: 'source' }, target: { data: 'target' } });
    const [source, target] = await getSourceAndTarget('/api/starship/variables', TARGET, 'token');
    expect(source.data).toBe('source');
    expect(target.data).toBe('target');
    expect(axios.get).toHaveBeenCalledWith('http://localhost:8080/api/starship/variables');
  });

  test('names the instance with the endpoint disabled', async () => {
    respond({ source: { data: [] }, target: disabled('AIRFLOW__STARSHIP__ENABLE_VARIABLES') });
    await expect(getSourceAndTarget('/api/starship/variables', TARGET, 'token')).rejects.toMatchObject({
      disabledInstances: ['target'],
    });
  });

  test('names both instances when both are disabled', async () => {
    respond({
      source: disabled('AIRFLOW__STARSHIP__ENABLE_VARIABLES'),
      target: disabled('AIRFLOW__STARSHIP__ENABLE_VARIABLES'),
    });
    await expect(getSourceAndTarget('/api/starship/variables', TARGET, 'token')).rejects.toMatchObject({
      disabledInstances: ['source', 'target'],
    });
  });

  test('other errors take precedence over a disabled endpoint', async () => {
    const unauthorized = Object.assign(new Error('401'), { response: { status: 401 } });
    respond({ source: disabled('AIRFLOW__STARSHIP__ENABLE_VARIABLES'), target: unauthorized });
    await expect(getSourceAndTarget('/api/starship/variables', TARGET, 'token')).rejects.toBe(unauthorized);
  });
});
