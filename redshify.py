import boto3
from botocore.exceptions import ClientError
import logging
from typing import Dict, List, Optional
import socket
import json

# Set up logging configuration
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

class RedshiftClusterManager:
    """
    A class to manage and retrieve information about AWS Redshift clusters.
    """
    
    def __init__(self, region_name='ap-southeast-2'):
        """Initialize the Redshift client."""
        try:
            print(f"Initializing RedshiftClusterManager with region: {region_name}")  # Debug print
            self.redshift_client = boto3.client('redshift', region_name=region_name)
            self.region = region_name
            self.cluster_data = []
            # Verify the endpoint after client creation
            endpoint = self.redshift_client._endpoint.host
            print(f"Redshift client endpoint: {endpoint}")  # Debug print
        except Exception as e:
            logger.error(f"Failed to initialize Redshift client: {str(e)}")
            raise

    def resolve_dns_to_ip(self, hostname: str) -> List[str]:
        """
        Resolve a DNS hostname to its IP addresses.
        """
        try:
            clean_hostname = hostname.replace('https://', '').replace('http://', '')
            clean_hostname = clean_hostname.split('/')[0]
            print(f"Attempting to resolve hostname: {clean_hostname}")  # Debug print
            
            _, _, ip_addresses = socket.gethostbyname_ex(clean_hostname)
            print(f"Resolved {clean_hostname} to IP addresses: {ip_addresses}")  # Debug print
            return ip_addresses
        except socket.gaierror as e:
            logger.error(f"DNS resolution failed for {hostname}: {str(e)}")
            raise

    def get_api_endpoint_info(self) -> Dict[str, List[str]]:
        """
        Get Redshift API endpoint information.
        """
        endpoint_url = self.redshift_client._endpoint.host
        print(f"Getting API endpoint info for: {endpoint_url}")  # Debug print
        try:
            ip_addresses = self.resolve_dns_to_ip(endpoint_url)
            return {
                'endpoint': endpoint_url,
                'ip_addresses': ip_addresses,
                'region': self.region
            }
        except socket.gaierror as e:
            logger.error(f"Failed to resolve API endpoint: {str(e)}")
            return {
                'endpoint': endpoint_url,
                'ip_addresses': [],
                'region': self.region
            }

    def get_cluster_info(self) -> List[Dict]:
        """
        Retrieve information about all Redshift clusters.
        """
        try:
            print(f"Retrieving clusters from region: {self.region}")  # Debug print
            response = self.redshift_client.describe_clusters()
            return response.get('Clusters', [])
        except ClientError as e:
            logger.error(f"AWS API error: {str(e)}")
            raise
        except Exception as e:
            logger.error(f"Unexpected error: {str(e)}")
            raise

    def process_clusters(self) -> Dict:
        """
        Process and log information about Redshift clusters and their endpoints.
        Returns a dictionary with all cluster information.
        """
        try:
            result = {
                'api_endpoint': {},
                'clusters': []
            }

            # Get API endpoint information
            api_info = self.get_api_endpoint_info()
            result['api_endpoint'] = api_info
            logger.info(f"Redshift API endpoint: {api_info['endpoint']}")
            logger.info(f"Resolved IP addresses: {api_info['ip_addresses']}")
            logger.info(f"Region: {api_info['region']}")

            # Get cluster information
            clusters = self.get_cluster_info()
            logger.info(f"Successfully retrieved {len(clusters)} Redshift clusters")

            # Process each cluster
            for cluster in clusters:
                cluster_info = self._process_single_cluster(cluster)
                if cluster_info:
                    result['clusters'].append(cluster_info)

            return result

        except Exception as e:
            logger.error(f"Error processing clusters: {str(e)}")
            raise

    def _process_single_cluster(self, cluster: Dict) -> Dict:
        """
        Process and log information about a single cluster.
        """
        cluster_info = {
            'cluster_identifier': cluster.get('ClusterIdentifier', 'Unknown'),
            'endpoint': None,
            'ip_addresses': [],
            'region': self.region
        }

        endpoint_info = cluster.get('Endpoint', {})
        
        if not endpoint_info:
            logger.warning(f"No endpoint information for cluster {cluster_info['cluster_identifier']}")
            return cluster_info

        endpoint_address = endpoint_info.get('Address')
        if not endpoint_address:
            logger.warning(f"No endpoint address for cluster {cluster_info['cluster_identifier']}")
            return cluster_info

        try:
            cluster_info['endpoint'] = endpoint_address
            cluster_info['ip_addresses'] = self.resolve_dns_to_ip(endpoint_address)
            logger.info(f"Cluster {cluster_info['cluster_identifier']} IP addresses: {cluster_info['ip_addresses']}")
        except socket.gaierror as e:
            logger.error(f"Could not resolve IP for cluster {cluster_info['cluster_identifier']}: {str(e)}")

        return cluster_info

def lambda_handler(event: Dict, context: Optional[object]) -> Dict:
    """
    AWS Lambda handler function.
    """
    try:
        # Debug: Print AWS configuration
        session = boto3.session.Session()
        print(f"AWS Session Default Region: {session.region_name}")
        
        # Initialize with ap-southeast-2 region
        cluster_manager = RedshiftClusterManager(region_name='ap-southeast-2')
        result = cluster_manager.process_clusters()
        
        # Format the response with more detailed information
        response_body = {
            'message': 'Successfully retrieved Redshift cluster information',
            'region': 'ap-southeast-2',
            'data': result
        }
        
        return {
            'statusCode': 200,
            'body': json.dumps(response_body, indent=2)
        }
    except Exception as e:
        logger.error(f"Lambda handler error: {str(e)}")
        return {
            'statusCode': 500,
            'body': json.dumps({
                'message': f'Error: {str(e)}',
                'data': None,
                'region': 'ap-southeast-2'
            })
        }

if __name__ == "__main__":
    # When running locally, this will execute
    response = lambda_handler({}, None)
    print("Lambda Response:")
    print(json.dumps(json.loads(response['body']), indent=2))
