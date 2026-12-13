import { describe, expect, test } from 'vitest';
import { renderHook } from '@testing-library/react';
import { AppProvider, useAppState } from '../../src/AppContext';

describe('AppProvider saved state', () => {
  test('drops saved keys that are no longer part of the state', () => {
    localStorage.setItem('starship-config', JSON.stringify({ limit: 5, removedFeatureSetting: 'x' }));

    const { result } = renderHook(() => useAppState(), { wrapper: AppProvider });

    expect(result.current.limit).toBe(5);
    expect(result.current).not.toHaveProperty('removedFeatureSetting');
    expect(JSON.parse(localStorage.getItem('starship-config'))).not.toHaveProperty('removedFeatureSetting');
  });
});
