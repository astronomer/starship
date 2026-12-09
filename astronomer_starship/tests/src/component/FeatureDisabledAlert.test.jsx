import PropTypes from 'prop-types';
import { describe, expect, test } from 'vitest';
import { render, screen } from '@testing-library/react';
import { ChakraProvider } from '@chakra-ui/react';
import FeatureDisabledAlert from '../../../src/component/FeatureDisabledAlert';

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
        <FeatureDisabledAlert envVar="AIRFLOW__STARSHIP__ENABLE_ENV_VARS" instance="target" reason="Secrets." />
      </ChakraWrapper>,
    );

    expect(screen.getByText('This feature is disabled on the target Airflow')).toBeInTheDocument();
    expect(screen.getByText('AIRFLOW__STARSHIP__ENABLE_ENV_VARS=True')).toBeInTheDocument();
    expect(screen.getByText('Secrets.')).toBeInTheDocument();
  });
});
