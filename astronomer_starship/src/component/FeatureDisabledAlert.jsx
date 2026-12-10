import { Alert, AlertDescription, AlertIcon, AlertTitle, Code, Text, VStack } from '@chakra-ui/react';
import PropTypes from 'prop-types';

const DEFAULT_REASON = 'It is off by default because it can expose secrets.';

/**
 * Explains that a Starship endpoint is switched off, and which environment variable turns it on
 */
export default function FeatureDisabledAlert({ envVar, instances = ['source'], reason = DEFAULT_REASON }) {
  const where = instances.length > 1 ? 'source and target' : instances[0];
  const deployments = instances.length > 1 ? 'deployments' : 'deployment';
  return (
    <Alert status="warning" borderRadius="md" alignItems="flex-start">
      <AlertIcon />
      <VStack align="start" spacing={1}>
        <AlertTitle>This feature is disabled on the {where} Airflow</AlertTitle>
        <AlertDescription fontSize="sm">
          <Text>
            To enable it, set <Code>{envVar}=True</Code> in the environment of the {where} Airflow {deployments}.
          </Text>
          {reason && <Text mt={1}>{reason}</Text>}
        </AlertDescription>
      </VStack>
    </Alert>
  );
}

FeatureDisabledAlert.propTypes = {
  envVar: PropTypes.string.isRequired,
  instances: PropTypes.arrayOf(PropTypes.oneOf(['source', 'target'])),
  reason: PropTypes.string,
};
