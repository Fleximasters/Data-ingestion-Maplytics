#!/usr/bin/env python3
"""
ONS (Office for National Statistics) Data Extractor
Extracts UK demographic and census data from ONS APIs
"""

import requests
import pandas as pd
import logging
from typing import Dict, List, Optional
import time

class ONSExtractor:
    """Extract data from ONS APIs for UK demographics and census"""
    
    def __init__(self, api_key: Optional[str] = None):
        self.base_url = "https://api.beta.ons.gov.uk/v1"
        self.api_key = api_key
        self.session = requests.Session()
        
        if self.api_key:
            self.session.headers.update({'Authorization': f'Bearer {self.api_key}'})
        
        self.logger = logging.getLogger(__name__)
        
    def extract_postcode_demographics(self, postcode_area: str) -> pd.DataFrame:
        """Extract demographic data for a postcode area"""
        
        try:
            # Example endpoint for demographic data
            endpoint = f"{self.base_url}/datasets/census-2021/demographics"
            
            params = {
                'geography': postcode_area,
                'format': 'json'
            }
            
            response = self.session.get(endpoint, params=params)
            response.raise_for_status()
            
            data = response.json()
            df = pd.DataFrame(data.get('data', []))
            
            if not df.empty:
                df['extraction_date'] = pd.Timestamp.now()
                df['postcode_area'] = postcode_area
            
            self.logger.info(f"Extracted {len(df)} demographic records for {postcode_area}")
            return df
            
        except Exception as e:
            self.logger.error(f"Error extracting ONS data for {postcode_area}: {e}")
            return pd.DataFrame()
    
    def extract_uk_postcodes(self) -> pd.DataFrame:
        """Extract UK postcode geographical data"""
        
        try:
            endpoint = f"{self.base_url}/postcodes"
            
            response = self.session.get(endpoint)
            response.raise_for_status()
            
            data = response.json()
            df = pd.DataFrame(data.get('postcodes', []))
            
            if not df.empty:
                df['extraction_date'] = pd.Timestamp.now()
            
            self.logger.info(f"Extracted {len(df)} postcode records")
            return df
            
        except Exception as e:
            self.logger.error(f"Error extracting postcode data: {e}")
            return pd.DataFrame()
    
    def extract_business_demographics(self, region: str) -> pd.DataFrame:
        """Extract business demographic data for a region"""
        
        try:
            endpoint = f"{self.base_url}/datasets/business-demography"
            
            params = {
                'region': region,
                'format': 'json'
            }
            
            response = self.session.get(endpoint, params=params)
            response.raise_for_status()
            
            data = response.json()
            df = pd.DataFrame(data.get('businesses', []))
            
            if not df.empty:
                df['extraction_date'] = pd.Timestamp.now()
                df['region'] = region
            
            self.logger.info(f"Extracted {len(df)} business records for {region}")
            return df
            
        except Exception as e:
            self.logger.error(f"Error extracting business data for {region}: {e}")
            return pd.DataFrame()

if __name__ == "__main__":
    # Test the extractor
    extractor = ONSExtractor()
    
    # Test postcode demographics for South East
    se_demographics = extractor.extract_postcode_demographics("SE")
    print(f"SE Demographics: {len(se_demographics)} records")
    
    # Test business demographics for South West  
    sw_businesses = extractor.extract_business_demographics("SW")
    print(f"SW Businesses: {len(sw_businesses)} records")