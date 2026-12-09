import { Alert, AlertDescription, AlertIcon, AlertTitle, Code, Text, VStack } from '@chakra-ui/react';
import PropTypes from 'prop-types';

/**
 * Explains that a Starship endpoint is switched off, and which environment variable turns it on
 */
export default function FeatureDisabledAlert({ envVar, instance = 'source', reason = null }) {
  return (
    <Alert status="warning" borderRadius="md" alignItems="flex-start">
      <AlertIcon />
      <VStack align="start" spacing={1}>
        <AlertTitle>This feature is disabled on the {instance} Airflow</AlertTitle>
        <AlertDescription fontSize="sm">
          <Text>
            To enable it, set <Code>{envVar}=True</Code> in the environment of the {instance} Airflow deployment.
          </Text>
          {reason && <Text mt={1}>{reason}</Text>}
        </AlertDescription>
      </VStack>
    </Alert>
  );
}

FeatureDisabledAlert.propTypes = {
  envVar: PropTypes.string.isRequired,
  instance: PropTypes.oneOf(['source', 'target']),
  reason: PropTypes.string,
};
