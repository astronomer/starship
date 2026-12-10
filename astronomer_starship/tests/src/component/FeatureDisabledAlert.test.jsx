import PropTypes from 'prop-types';
import { describe, expect, test } from 'vitest';
import { render, screen } from '@testing-library/react';
import { ChakraProvider } from '@chakra-ui/react';
import FeatureDisabledAlert from '../../../src/component/FeatureDisabledAlert';
import PageLoading from '../../../src/component/PageLoading';

function ChakraWrapper({ children }) {
  return <ChakraProvider>{children}</ChakraProvider>;
}

ChakraWrapper.propTypes = {
  children: PropTypes.node.isRequired,
};

describe('FeatureDisabledAlert', () => {
  test('names the environment variable and the source instance by default', () => {
    render(
      <ChakraWrapper>
        <FeatureDisabledAlert envVar="AIRFLOW__STARSHIP__ENABLE_CONNECTIONS" />
      </ChakraWrapper>,
    );

    expect(screen.getByText('This feature is disabled on the source Airflow')).toBeInTheDocument();
    expect(screen.getByText('AIRFLOW__STARSHIP__ENABLE_CONNECTIONS=True')).toBeInTheDocument();
  });

  test('names the target instance and shows the reason', () => {
    render(
      <ChakraWrapper>
        <FeatureDisabledAlert envVar="AIRFLOW__STARSHIP__ENABLE_ENV_VARS" instances={['target']} reason="Secrets." />
      </ChakraWrapper>,
    );

    expect(screen.getByText('This feature is disabled on the target Airflow')).toBeInTheDocument();
    expect(screen.getByText('AIRFLOW__STARSHIP__ENABLE_ENV_VARS=True')).toBeInTheDocument();
    expect(screen.getByText('Secrets.')).toBeInTheDocument();
  });

  test('names both instances', () => {
    render(
      <ChakraWrapper>
        <FeatureDisabledAlert envVar="AIRFLOW__STARSHIP__ENABLE_VARIABLES" instances={['source', 'target']} />
      </ChakraWrapper>,
    );

    expect(screen.getByText('This feature is disabled on the source and target Airflow')).toBeInTheDocument();
    expect(screen.getByText('It is off by default because it can expose secrets.')).toBeInTheDocument();
  });
});

describe('PageLoading', () => {
  test('shows the feature-disabled alert for a disabled endpoint', () => {
    const error = {
      message: 'Request failed with status code 404',
      response: { status: 404, data: { error: 'off', env_var: 'AIRFLOW__STARSHIP__ENABLE_CONNECTIONS' } },
      disabledInstances: ['target'],
    };
    render(
      <ChakraWrapper>
        <PageLoading error={error} />
      </ChakraWrapper>,
    );

    expect(screen.getByText('This feature is disabled on the target Airflow')).toBeInTheDocument();
    expect(screen.getByText('AIRFLOW__STARSHIP__ENABLE_CONNECTIONS=True')).toBeInTheDocument();
    expect(screen.queryByText('Error fetching data')).not.toBeInTheDocument();
  });

  test('shows the generic error otherwise', () => {
    render(
      <ChakraWrapper>
        <PageLoading error={new Error('Network Error')} />
      </ChakraWrapper>,
    );

    expect(screen.getByText('Error fetching data')).toBeInTheDocument();
    expect(screen.getByText('Network Error')).toBeInTheDocument();
  });
});
