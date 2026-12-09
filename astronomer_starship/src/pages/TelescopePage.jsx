import { useState, useMemo, useCallback } from 'react';
import {
  Box,
  Button,
  CircularProgress,
  FormControl,
  FormErrorMessage,
  FormHelperText,
  FormLabel,
  HStack,
  Heading,
  Input,
  InputGroup,
  Text,
  Tooltip,
  VStack,
  useToast,
  Stack,
} from '@chakra-ui/react';
import { GoDownload, GoUpload } from 'react-icons/go';
import { ArrowBackIcon, RepeatIcon } from '@chakra-ui/icons';
import axios from 'axios';
import { FaCheck } from 'react-icons/fa';
import { NavLink } from 'react-router-dom';
import { useAppDispatch, useTelescopeConfig } from '../AppContext';
import constants from '../constants';
import FeatureDisabledAlert from '../component/FeatureDisabledAlert';
import { featureDisabledEnvVar, localRoute } from '../util';

export default function TelescopePage() {
  const { telescopeOrganizationId, telescopePresignedUrl } = useTelescopeConfig();
  const dispatch = useAppDispatch();

  const [isUploading, setIsUploading] = useState(false);
  const [isUploadComplete, setIsUploadComplete] = useState(false);
  const [error, setError] = useState(null);
  const [isDownloading, setIsDownloading] = useState(false);
  const [disabledEnvVar, setDisabledEnvVar] = useState(null);
  const toast = useToast();

  const route = useMemo(() => {
    const baseRoute = localRoute(constants.TELESCOPE_ROUTE);
    if (telescopeOrganizationId) {
      const params = new URLSearchParams({ organization: telescopeOrganizationId });
      if (telescopePresignedUrl) {
        params.set('presigned_url', telescopePresignedUrl);
      }
      return `${baseRoute}?${params.toString()}`;
    }
    return baseRoute;
  }, [telescopeOrganizationId, telescopePresignedUrl]);

  const filename = useMemo(
    () => `${telescopeOrganizationId}.${new Date().toISOString().slice(0, 10)}.data.json`,
    [telescopeOrganizationId],
  );

  const handleError = useCallback(
    (err) => {
      const envVar = featureDisabledEnvVar(err);
      if (envVar) {
        setDisabledEnvVar(envVar);
      } else {
        toast({
          title: err.response?.data?.error || err.response?.data || err.message,
          status: 'error',
          isClosable: true,
          variant: 'outline',
          duration: 4000,
        });
      }
      setError(err);
    },
    [toast],
  );

  const handleUpload = useCallback(async () => {
    setIsUploading(true);
    setError(null);
    try {
      await axios.get(route);
      setIsUploadComplete(true);
    } catch (err) {
      handleError(err);
    } finally {
      setIsUploading(false);
    }
  }, [route, handleError]);

  // Fetch the report instead of linking to it, so an error is shown rather than saved as the report
  const handleDownload = useCallback(async () => {
    setIsDownloading(true);
    setError(null);
    try {
      const res = await axios.get(route);
      const blob = new Blob([JSON.stringify(res.data)], { type: 'application/json' });
      const url = URL.createObjectURL(blob);
      const link = document.createElement('a');
      link.href = url;
      link.download = filename;
      document.body.appendChild(link);
      link.click();
      link.remove();
      URL.revokeObjectURL(url);
    } catch (err) {
      handleError(err);
    } finally {
      setIsDownloading(false);
    }
  }, [route, filename, handleError]);

  const handleReset = useCallback(() => {
    dispatch({ type: 'set-telescope-org', telescopeOrganizationId: '' });
    dispatch({ type: 'set-telescope-presigned-url', telescopePresignedUrl: '' });
    setIsUploadComplete(false);
    setError(null);
    setDisabledEnvVar(null);
  }, [dispatch]);

  return (
    <Box>
      <Stack
        direction={{ base: 'column', md: 'row' }}
        justify="space-between"
        align={{ base: 'flex-start', md: 'center' }}
        mb={3}
      >
        <Box>
          <Heading size="md" mb={0.5}>
            Telescope
          </Heading>
          <Text fontSize="xs" color="gray.600">
            Gather metadata from an Airflow instance to collect insights.
          </Text>
        </Box>
        <HStack>
          <Button size="sm" leftIcon={<ArrowBackIcon />} as={NavLink} to="/setup" variant="outline">
            Back to Setup
          </Button>
          <Button size="sm" leftIcon={<RepeatIcon />} onClick={handleReset} variant="outline">
            Reset
          </Button>
        </HStack>
      </Stack>

      <VStack spacing={3} align="stretch" w="100%">
        {disabledEnvVar && (
          <Box maxW="xl">
            <FeatureDisabledAlert
              envVar={disabledEnvVar}
              instance="source"
              reason="It is off by default because the Telescope report includes the unmasked Airflow configuration, such as the metadata database connection and secret keys."
            />
          </Box>
        )}
        <Box maxW="xl">
          <FormControl marginY="2%">
            <FormLabel htmlFor="telescopeOrg" mb={1}>
              Organization
            </FormLabel>
            <InputGroup size="sm">
              <Input
                id="telescopeOrg"
                placeholder="Astronomer, LLC"
                value={telescopeOrganizationId}
                onChange={(e) =>
                  dispatch({
                    type: 'set-telescope-org',
                    telescopeOrganizationId: e.target.value,
                  })
                }
              />
            </InputGroup>
            <FormHelperText fontSize="xs">
              The ID of the Astronomer Organization to associate with this report.
            </FormHelperText>
          </FormControl>

          <FormControl mb={2}>
            <FormLabel htmlFor="telescopePresignedUrl" mb={1}>
              Pre-signed URL
            </FormLabel>
            <InputGroup size="sm">
              <Input
                id="telescopePresignedUrl"
                placeholder="https://storage.googleapis.com/astronomer-telescope/..."
                value={telescopePresignedUrl}
                onChange={(e) =>
                  dispatch({
                    type: 'set-telescope-presigned-url',
                    telescopePresignedUrl: e.target.value,
                  })
                }
              />
            </InputGroup>
            <FormHelperText fontSize="xs">(Optional) Enter a pre-signed URL to submit the report.</FormHelperText>
            <FormErrorMessage>Please fill both parts.</FormErrorMessage>
          </FormControl>

          <HStack spacing={2}>
            <Tooltip hasArrow label="Upload the report via pre-signed url to Astronomer">
              <Button
                size="sm"
                variant="outline"
                leftIcon={isUploading ? <span /> : isUploadComplete ? <FaCheck /> : <GoUpload />}
                isDisabled={isUploading || isUploadComplete || !telescopePresignedUrl || !telescopeOrganizationId}
                colorScheme={isUploadComplete ? 'green' : error ? 'red' : 'gray'}
                onClick={handleUpload}
              >
                {isUploading ? (
                  <CircularProgress thickness="20px" size="30px" isIndeterminate />
                ) : isUploadComplete ? (
                  'Done'
                ) : error ? (
                  'Error!'
                ) : (
                  'Upload'
                )}
              </Button>
            </Tooltip>

            <Tooltip hasArrow label="Download the report">
              <Button
                size="sm"
                leftIcon={<GoDownload />}
                isDisabled={!telescopeOrganizationId || isDownloading}
                isLoading={isDownloading}
                onClick={handleDownload}
              >
                Download
              </Button>
            </Tooltip>
          </HStack>
        </Box>
      </VStack>
    </Box>
  );
}
