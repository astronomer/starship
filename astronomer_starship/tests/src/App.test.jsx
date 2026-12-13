import { ChakraProvider } from '@chakra-ui/react';
import { render, waitFor } from '@testing-library/react';
import { createHashRouter } from 'react-router-dom';
import { expect, test, vi } from 'vitest';
import App from '../../src/App';

vi.mock('react-router-dom', async (importOriginal) => {
  const router = await importOriginal();
  return {
    ...router,
    createHashRouter: vi.fn((routes) => router.createMemoryRouter(routes, { initialEntries: ['/telescope'] })),
  };
});

vi.mock('../../src/pages/SetupPage', () => ({ default: () => null }));

test('redirects a retired Telescope bookmark to Setup', async () => {
  const router = vi.mocked(createHashRouter).mock.results[0].value;
  const navigate = router.navigate.bind(router);
  // Stop after the first redirect so a regression cannot loop during the test.
  vi.spyOn(router, 'navigate').mockImplementationOnce(navigate).mockResolvedValue(undefined);

  render(
    <ChakraProvider>
      <App />
    </ChakraProvider>,
  );

  await waitFor(() => expect(router.state.location.pathname).toBe('/setup'));
});
