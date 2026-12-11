import axios from 'axios';
import axiosRetry from 'axios-retry';

/**
 * Axios instance configured with exponential backoff retry logic.
 * Retries on transient errors: 429 (rate limit), 502 (bad gateway), 503 (service unavailable).
 *
 * Configuration:
 * - 3 retries max
 * - Exponential backoff delay with jitter
 * - Respects Retry-After header when present
 */
export const axiosWithRetry = axios.create();

axiosRetry(axiosWithRetry, {
  retries: 3,
  retryDelay: (retryCount, error) => {
    // Check for Retry-After header first
    const retryAfter = error.response?.headers?.['retry-after'];
    if (retryAfter) {
      const seconds = parseInt(retryAfter, 10);
      if (!Number.isNaN(seconds)) {
        return seconds * 1000;
      }
    }
    // Exponential backoff with jitter
    return axiosRetry.exponentialDelay(retryCount, error, 1000);
  },
  retryCondition: (error) => {
    // Retry on transient errors only
    const status = error.response?.status;
    return status === 429 || status === 502 || status === 503;
  },
});

/**
 * Returns the PAT URL for a given Airflow URL
 * for Astro that's https://cloud.astronomer.io/token
 * for Software (like https://deployments.basedomain.com/airflow/...) it's https://basedomain.com/token
 * @param targetUrl
 * @returns {string}
 *
 * > tokenUrlFromAirflowUrl('https://cloud.astronomer.io/...')
 * 'https://cloud.astronomer.io/token'
 */
export function tokenUrlFromAirflowUrl(targetUrl) {
  // Software
  if (!targetUrl.includes('astronomer.run')) {
    const urlBody = targetUrl.split('://')[1];
    if (urlBody) {
      const url = urlBody.split('/', 1)[0] || urlBody;
      const basedomain = url.split('deployments.', 2)[1] || url;
      return `https://${basedomain}/token`;
    }
  }
  // Astro
  return 'https://cloud.astronomer.io/token';
}

/**
 * Returns the target URL from the URL parts for Astro or Software
 * @param urlOrgPart - the org part for astro, or basedomain for software
 * @param urlDeploymentPart - the deployment hash for astro or space-name-1234 for software
 * @param isAstro - bool for whether it's astro
 * @returns {string} - url
 */
export function getTargetUrlFromParts(urlOrgPart, urlDeploymentPart, isAstro) {
  return isAstro
    ? `https://${urlOrgPart}.astronomer.run/${urlDeploymentPart}`
    : `https://deployments.${urlOrgPart}/${urlDeploymentPart}/airflow`;
}

/**
 * Parses an Airflow webserver URL and extracts the relevant parts.
 * Recognizes Astro and Software URL formats specifically; any other Airflow URL
 * (self-hosted/OSS, or anything else) is still accepted as a valid, generic target.
 *
 * Astro format: https://{org}.astronomer.run/{deployment}[/home]
 * Software format: https://deployments.{basedomain}/{release-name}/airflow[/home]
 * Anything else: accepted as-is (trailing /home and trailing slash stripped)
 *
 * @param {string} url - The full Airflow webserver URL
 * @returns {{ targetUrl: string, urlOrgPart: string, urlDeploymentPart: string,
 *             isAstro: boolean, isValid: boolean }}
 */
export function parseAirflowUrl(url) {
  const result = {
    targetUrl: '',
    urlOrgPart: '',
    urlDeploymentPart: '',
    isAstro: true,
    isValid: false,
  };

  if (!url || typeof url !== 'string') {
    return result;
  }

  // Clean and normalize URL
  let cleanUrl = url.trim();

  // Add https:// if no protocol specified
  if (!cleanUrl.startsWith('http://') && !cleanUrl.startsWith('https://')) {
    cleanUrl = `https://${cleanUrl}`;
  }

  try {
    const parsed = new URL(cleanUrl);
    const { hostname, pathname } = parsed;

    // Check if it's Astro (*.astronomer.run)
    if (hostname.endsWith('.astronomer.run')) {
      result.isAstro = true;
      // Extract org part (everything before .astronomer.run)
      result.urlOrgPart = hostname.replace('.astronomer.run', '');

      // Extract deployment part from pathname (first segment, ignoring /home)
      const pathParts = pathname.split('/').filter(Boolean);
      // Remove 'home' if it's the last segment
      if (pathParts[pathParts.length - 1] === 'home') {
        pathParts.pop();
      }
      result.urlDeploymentPart = pathParts[0] || '';

      // Build clean target URL
      if (result.urlOrgPart && result.urlDeploymentPart) {
        result.targetUrl = `https://${result.urlOrgPart}.astronomer.run/${result.urlDeploymentPart}`;
        result.isValid = true;
      }
    } else if (hostname.startsWith('deployments.')) {
      // Software format
      result.isAstro = false;
      // Extract basedomain (everything after deployments.)
      result.urlOrgPart = hostname.replace('deployments.', '');

      // Extract release name from pathname
      // pathname is like /release-name-1234/airflow/home
      const pathParts = pathname.split('/').filter(Boolean);
      // First part should be the release name
      result.urlDeploymentPart = pathParts[0] || '';

      // Build clean target URL
      if (result.urlOrgPart && result.urlDeploymentPart) {
        result.targetUrl = `https://deployments.${result.urlOrgPart}/${result.urlDeploymentPart}/airflow`;
        result.isValid = true;
      }
    } else {
      // Any other Airflow URL (self-hosted/OSS, or anything else) — accepted as-is, no shape
      // check. `isAstro` is left at its existing default; env var migration / Houston lookup
      // behavior for non-Astro/Software targets is unchanged.
      let cleanPath = pathname.replace(/\/+$/, '');
      if (cleanPath.endsWith('/home')) {
        cleanPath = cleanPath.slice(0, -'/home'.length);
      }
      result.targetUrl = `${parsed.protocol}//${parsed.host}${cleanPath}`;
      result.isValid = true;
    }
  } catch {
    // Invalid URL
    return result;
  }

  return result;
}

/**
 * Returns the local URL for a given route by splitting at 'starship'
 *
 * @param {string} route - The route to append
 * @returns {string} - The full local URL
 */
export function localRoute(route) {
  const localUrl = window.location.href.split('/starship', 1)[0];
  return localUrl + route;
}

/**
 * Returns the remote URL for a given route by combining the target URL and route
 *
 * @param {string} targetUrl - The base target URL
 * @param {string} route - The route to append
 * @returns {string} - The full remote URL
 */
export function remoteRoute(targetUrl, route) {
  return targetUrl + route;
}

/**
 * Returns the local proxy URL for a given URL (to avoid CORS issues)
 *
 * @param {string} url - The URL to proxy
 * @returns {string} - The proxied URL
 */
export function proxyUrl(url) {
  return localRoute(`/starship/proxy?url=${encodeURIComponent(url)}`);
}

/**
 * Returns the headers for the proxy (to avoid CORS issues)
 *
 * @param {string} token - The authentication token
 * @returns {Object} - Headers object with Starship-Proxy-Token
 */
export function proxyHeaders(token) {
  return {
    'Starship-Proxy-Token': token,
  };
}

/**
 * Fetches data from both the local and remote endpoints
 * @param localRouteUrl
 * @param remoteRouteUrl
 * @param token
 * @param loadingDispatch - a dispatch route to call to set the loading variable
 * @param dataDispatch - dispatch route to call to set the data variables
 * @param errorDispatch - dispatch route to call to set the error variable
 */
export async function fetchData(localRouteUrl, remoteRouteUrl, token, loadingDispatch, dataDispatch, errorDispatch) {
  if (loadingDispatch) {
    loadingDispatch();
  }

  try {
    const [localRes, remoteRes] = await Promise.all([
      axios.get(localRouteUrl),
      axios.get(proxyUrl(remoteRouteUrl), { headers: proxyHeaders(token) }),
    ]);

    if (
      localRes.status === 200 &&
      localRes.headers['content-type'] === 'application/json' &&
      remoteRes.status === 200 &&
      remoteRes.headers['content-type'] === 'application/json'
    ) {
      dataDispatch(localRes, remoteRes);
    } else {
      errorDispatch(new Error('Invalid response: expected JSON content-type'));
    }
  } catch (err) {
    errorDispatch(err);
  }
}

export function objectWithoutKey(object, key) {
  const { [key]: _, ...otherKeys } = object;
  return otherKeys;
}

/**
 * Constructs and returns the URL for the Astro Deployment Environment Variable API route
 *
 * @param {string} organizationId
 * @param {string} deploymentId
 * @returns {string} - The URL for the Astro Environment Variable service.
 */
export function getAstroEnvVarRoute(organizationId, deploymentId) {
  return `https://api.astronomer.io/platform/v1beta1/organizations/${organizationId}/deployments/${deploymentId}`;
}

/**
 * Constructs and returns the URL for a Houston API
 *
 * @param {string} basedomain
 * @returns {string} - The URL for the Houston service.
 */
export function getHoustonRoute(basedomain) {
  return `https://houston.${basedomain}/v1/`;
}

/**
 * Returns the DAG view URL based on Airflow version
 * Airflow 2.x: /dags/{dag_id}/grid
 * Airflow 3.x: /dags/{dag_id}
 *
 * @param {string} dagId - The DAG ID
 * @param {string} airflowVersion - The Airflow version string (e.g., "2.8.1", "3.0.0")
 * @returns {string} - The path to the DAG view
 */
export function getDagViewPath(dagId, airflowVersion) {
  const majorVersion = parseInt(airflowVersion?.split('.')[0] || '2', 10);
  if (majorVersion >= 3) {
    return `/dags/${dagId}`;
  }
  // Airflow 2.x uses grid view
  return `/dags/${dagId}/grid`;
}

/**
 * If a Starship request failed because a `[starship]` Airflow config option switches the endpoint off,
 * returns the environment variable that turns it on, otherwise null.
 *
 * @param {Error} error - The axios error
 * @returns {string|null} - e.g. "AIRFLOW__STARSHIP__ENABLE_ENV_VARS"
 */
export function featureDisabledEnvVar(error) {
  const envVar = error?.response?.status === 404 ? error.response.data?.env_var : null;
  return typeof envVar === 'string' && envVar ? envVar : null;
}

/**
 * GETs a Starship route from the source (local) and the target (via the proxy).
 * If either fails, throws that error. When the only failures are endpoints switched off by a `[starship]` option,
 * the error carries `disabledInstances` (e.g. ['source', 'target']), so the page can say where to turn it on.
 *
 * @param {string} route - The Starship API route, e.g. constants.VARIABLES_ROUTE
 * @param {string} targetUrl - The target Airflow URL
 * @param {string} token - The target token
 * @returns {Promise<[Object, Object]>} - The source and target axios responses
 */
export async function getSourceAndTarget(route, targetUrl, token) {
  const results = await Promise.allSettled([
    axios.get(localRoute(route)),
    axios.get(proxyUrl(targetUrl + route), { headers: proxyHeaders(token) }),
  ]);
  const failures = ['source', 'target']
    .map((instance, i) => ({ instance, ...results[i] }))
    .filter((result) => result.status === 'rejected');
  if (failures.length) {
    // Any other error (e.g. an expired token) takes precedence over a disabled endpoint
    const other = failures.find((failure) => !featureDisabledEnvVar(failure.reason));
    if (other) throw other.reason;
    const error = failures[0].reason;
    error.disabledInstances = failures.map((failure) => failure.instance);
    throw error;
  }
  return [results[0].value, results[1].value];
}
