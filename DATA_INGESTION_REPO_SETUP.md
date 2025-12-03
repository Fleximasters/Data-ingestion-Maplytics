# DATA-INGESTION-MAPLYTICS REPOSITORY SETUP
## Cost-Optimized UK Location Intelligence Data Pipeline

### 🎯 **REPOSITORY PURPOSE**
Transform the empty **Data-ingestion-Maplytics** repository into your enterprise-grade data ingestion infrastructure that integrates with:
- **Railway PostgreSQL + PostGIS** (your existing database)
- **100GB Google Drive** (your data lake)
- **Your main scraper platform** (FastAPI backend)

---

## 📁 **OPTIMAL REPOSITORY STRUCTURE**

```
Data-ingestion-Maplytics/
├── 📁 extractors/                    # Data source extractors
│   ├── ons_demographic_extractor.py
│   ├── companies_house_bulk_extractor.py
│   ├── land_registry_extractor.py
│   ├── transport_data_extractor.py
│   ├── geodata_extractor.py
│   └── base_extractor.py
│
├── 📁 processors/                    # Data cleaning & transformation
│   ├── data_harmonizer.py
│   ├── spatial_processor.py
│   ├── business_classifier.py
│   ├── ml_feature_generator.py
│   └── data_quality_validator.py
│
├── 📁 integrations/                  # External service integrations
│   ├── google_drive_manager.py
│   ├── railway_postgres_manager.py
│   ├── github_actions_utils.py
│   └── api_connectors.py
│
├── 📁 pipelines/                     # End-to-end data pipelines
│   ├── daily_uk_data_pipeline.py
│   ├── regional_expansion_pipeline.py
│   ├── ml_training_pipeline.py
│   └── analytics_cache_pipeline.py
│
├── 📁 config/                        # Configuration files
│   ├── data_sources.yaml
│   ├── pipeline_config.yaml
│   ├── database_schema.sql
│   └── quality_rules.json
│
├── 📁 monitoring/                    # Monitoring & reporting
│   ├── pipeline_health_monitor.py
│   ├── data_quality_reporter.py
│   ├── performance_analyzer.py
│   └── alert_manager.py
│
├── 📁 .github/workflows/             # GitHub Actions automation
│   ├── daily-data-ingestion.yml
│   ├── weekly-full-refresh.yml
│   ├── regional-expansion.yml
│   └── data-quality-checks.yml
│
├── 📁 docs/                          # Documentation
│   ├── README.md
│   ├── ARCHITECTURE.md
│   ├── COST_ANALYSIS.md
│   └── API_DOCUMENTATION.md
│
├── 📁 tests/                         # Testing
│   ├── test_extractors.py
│   ├── test_processors.py
│   ├── test_integrations.py
│   └── test_pipelines.py
│
├── 📁 scripts/                       # Utility scripts
│   ├── setup_infrastructure.py
│   ├── database_migration.py
│   ├── backup_manager.py
│   └── performance_optimizer.py
│
├── requirements.txt                  # Python dependencies
├── .env.example                     # Environment variables template
├── docker-compose.yml              # Local development setup
└── .gitignore                      # Git ignore rules
```

---

## 🚀 **KEY COMPONENTS TO IMPLEMENT**

### **1. Core Extractor Framework**

```python
# extractors/base_extractor.py
"""
Base extractor class for all UK data sources
Standardized interface for Railway PostgreSQL integration
"""
from abc import ABC, abstractmethod
import pandas as pd
from typing import Dict, List, Optional
import logging
from datetime import datetime

logger = logging.getLogger(__name__)

class BaseDataExtractor(ABC):
    """
    Base class for all data extractors
    Integrates with Railway PostgreSQL and Google Drive
    """
    
    def __init__(self, config: Dict):
        self.config = config
        self.extraction_metadata = {
            'extractor_name': self.__class__.__name__,
            'extraction_start': None,
            'extraction_end': None,
            'records_extracted': 0,
            'data_quality_score': 0.0,
            'errors': []
        }
    
    @abstractmethod
    def extract_data(self) -> pd.DataFrame:
        """Extract data from source - implement in subclass"""
        pass
    
    @abstractmethod
    def validate_data(self, df: pd.DataFrame) -> Dict[str, any]:
        """Validate extracted data quality"""
        pass
    
    def standardize_schema(self, df: pd.DataFrame) -> pd.DataFrame:
        """Standardize data schema for Railway PostgreSQL"""
        
        # Common standardizations
        standard_columns = {
            'extract_date': datetime.now(),
            'data_source': self.__class__.__name__,
            'data_quality_validated': True
        }
        
        for col, value in standard_columns.items():
            if col not in df.columns:
                df[col] = value
        
        return df
    
    def run_extraction_pipeline(self) -> Dict[str, any]:
        """Run complete extraction pipeline"""
        
        self.extraction_metadata['extraction_start'] = datetime.now()
        
        try:
            # Extract data
            logger.info(f"Starting {self.__class__.__name__} extraction")
            raw_data = self.extract_data()
            
            # Validate data
            validation_results = self.validate_data(raw_data)
            
            # Standardize schema
            processed_data = self.standardize_schema(raw_data)
            
            # Update metadata
            self.extraction_metadata.update({
                'extraction_end': datetime.now(),
                'records_extracted': len(processed_data),
                'data_quality_score': validation_results.get('quality_score', 0.0),
                'validation_results': validation_results
            })
            
            logger.info(f"✅ {self.__class__.__name__} completed: {len(processed_data):,} records")
            
            return {
                'success': True,
                'data': processed_data,
                'metadata': self.extraction_metadata
            }
            
        except Exception as e:
            self.extraction_metadata['errors'].append(str(e))
            logger.error(f"❌ {self.__class__.__name__} failed: {e}")
            
            return {
                'success': False,
                'error': str(e),
                'metadata': self.extraction_metadata
            }
```

### **2. Railway PostgreSQL Integration Manager**

```python
# integrations/railway_postgres_manager.py
"""
Railway PostgreSQL integration for UK location intelligence
Optimized for spatial data and analytics performance
"""
import psycopg2
import pandas as pd
from sqlalchemy import create_engine, text
import geopandas as gpd
from typing import Dict, List, Optional, Tuple
import logging

logger = logging.getLogger(__name__)

class RailwayPostgreSQLManager:
    """
    Optimized Railway PostgreSQL manager
    Handles spatial data, bulk inserts, and analytics
    """
    
    def __init__(self, database_url: str):
        self.database_url = database_url
        self.engine = create_engine(database_url)
        
    def bulk_upsert_businesses(self, df: pd.DataFrame, 
                              table: str = 'companies_house_enhanced_competitors') -> int:
        """Optimized bulk upsert for business data"""
        
        # Prepare data
        df_clean = df.copy()
        df_clean = df_clean.where(pd.notnull(df_clean), None)
        
        # Convert to records for bulk insert
        records = df_clean.to_dict('records')
        
        upsert_sql = f"""
            INSERT INTO {table} (
                company_number, company_name, company_status, company_type,
                address_snippet, incorporation_date, latitude, longitude,
                is_food_service, is_retail, classification_method,
                search_term, extraction_date
            ) VALUES (
                %(company_number)s, %(company_name)s, %(company_status)s, %(company_type)s,
                %(address_snippet)s, %(incorporation_date)s, %(latitude)s, %(longitude)s,
                %(is_food_service)s, %(is_retail)s, %(classification_method)s,
                %(search_term)s, %(extraction_date)s
            )
            ON CONFLICT (company_number) DO UPDATE SET
                latitude = EXCLUDED.latitude,
                longitude = EXCLUDED.longitude,
                classification_method = EXCLUDED.classification_method,
                search_term = EXCLUDED.search_term,
                extraction_date = EXCLUDED.extraction_date
        """
        
        with self.engine.connect() as conn:
            conn.execute(text(upsert_sql), records)
            conn.commit()
        
        logger.info(f"✅ Upserted {len(records)} business records")
        return len(records)
    
    def bulk_insert_demographics(self, df: pd.DataFrame) -> int:
        """Insert demographic data with spatial optimization"""
        
        # Ensure spatial columns
        if 'latitude' in df.columns and 'longitude' in df.columns:
            df['geom_point'] = df.apply(
                lambda row: f"POINT({row['longitude']} {row['latitude']})" 
                if pd.notnull(row['longitude']) and pd.notnull(row['latitude']) 
                else None, axis=1
            )
        
        # Bulk insert
        df.to_sql('demographic_zones', self.engine, 
                 if_exists='append', index=False, method='multi', chunksize=1000)
        
        logger.info(f"✅ Inserted {len(df)} demographic records")
        return len(df)
    
    def generate_ml_training_features(self, region: str) -> pd.DataFrame:
        """Generate ML features for specific region"""
        
        ml_features_sql = """
            WITH competitor_features AS (
                SELECT 
                    c.id,
                    c.company_name,
                    c.latitude,
                    c.longitude,
                    c.is_food_service,
                    c.is_retail,
                    ST_X(ST_Point(c.longitude, c.latitude)) as x_coord,
                    ST_Y(ST_Point(c.longitude, c.latitude)) as y_coord,
                    
                    -- Demographic context (3km radius)
                    AVG(d.population_total) FILTER (WHERE ST_DWithin(
                        ST_Point(c.longitude, c.latitude)::geography,
                        ST_Point(d.longitude, d.latitude)::geography,
                        3000
                    )) as pop_3km,
                    
                    AVG(d.income_median) FILTER (WHERE ST_DWithin(
                        ST_Point(c.longitude, c.latitude)::geography,
                        ST_Point(d.longitude, d.latitude)::geography,
                        3000
                    )) as income_3km,
                    
                    -- Competition density
                    COUNT(*) FILTER (WHERE ST_DWithin(
                        ST_Point(c.longitude, c.latitude)::geography,
                        ST_Point(c2.longitude, c2.latitude)::geography,
                        1000
                    ) AND c2.id != c.id) as competitors_1km
                    
                FROM companies_house_enhanced_competitors c
                LEFT JOIN demographic_zones d ON ST_DWithin(
                    ST_Point(c.longitude, c.latitude)::geography,
                    ST_Point(d.longitude, d.latitude)::geography,
                    5000
                )
                LEFT JOIN companies_house_enhanced_competitors c2 ON c2.is_food_service = true
                WHERE c.latitude IS NOT NULL 
                AND c.longitude IS NOT NULL
                AND c.search_term LIKE %(region_pattern)s
                GROUP BY c.id, c.company_name, c.latitude, c.longitude, 
                         c.is_food_service, c.is_retail
            )
            SELECT * FROM competitor_features
            WHERE pop_3km IS NOT NULL
        """
        
        with self.engine.connect() as conn:
            df = pd.read_sql_query(
                ml_features_sql, 
                conn, 
                params={'region_pattern': f'%{region}%'}
            )
        
        logger.info(f"✅ Generated ML features for {region}: {len(df)} records")
        return df
    
    def get_coverage_analytics(self) -> Dict[str, any]:
        """Get comprehensive data coverage analytics"""
        
        analytics_sql = """
            WITH coverage_summary AS (
                SELECT 
                    'businesses' as data_type,
                    COUNT(*) as total_records,
                    COUNT(CASE WHEN latitude IS NOT NULL THEN 1 END) as geocoded,
                    COUNT(DISTINCT classification_method) as data_sources,
                    MIN(extraction_date) as first_extraction,
                    MAX(extraction_date) as last_extraction
                FROM companies_house_enhanced_competitors
                
                UNION ALL
                
                SELECT 
                    'ml_training' as data_type,
                    COUNT(*) as total_records,
                    COUNT(CASE WHEN confidence_score > 0.8 THEN 1 END) as high_quality,
                    COUNT(DISTINCT data_source) as data_sources,
                    MIN(generation_date) as first_extraction,
                    MAX(generation_date) as last_extraction
                FROM ml_training_data
            ),
            regional_breakdown AS (
                SELECT 
                    'regional_coverage' as metric,
                    region,
                    COUNT(*) as count
                FROM ml_training_data
                GROUP BY region
            )
            SELECT * FROM coverage_summary
            UNION ALL
            SELECT metric as data_type, region as total_records, 
                   count as geocoded, NULL, NULL, NULL
            FROM regional_breakdown
        """
        
        with self.engine.connect() as conn:
            df = pd.read_sql_query(analytics_sql, conn)
        
        # Process results into structured analytics
        analytics = {}
        for _, row in df.iterrows():
            if row['data_type'] in ['businesses', 'ml_training']:
                analytics[row['data_type']] = {
                    'total_records': row['total_records'],
                    'geocoded_or_quality': row['geocoded'], 
                    'data_sources': row['data_sources'],
                    'date_range': f"{row['first_extraction']} to {row['last_extraction']}"
                }
            elif row['data_type'] == 'regional_coverage':
                if 'regional_breakdown' not in analytics:
                    analytics['regional_breakdown'] = {}
                analytics['regional_breakdown'][str(row['total_records'])] = row['geocoded']
        
        logger.info(f"📊 Coverage analytics: {analytics.get('businesses', {}).get('total_records', 0)} businesses")
        return analytics
```

### **3. GitHub Actions Integration**

```yaml
# .github/workflows/daily-data-ingestion.yml
name: Daily UK Location Intelligence Pipeline

on:
  schedule:
    - cron: '0 2 * * *'    # Daily at 2 AM UTC
  workflow_dispatch:
    inputs:
      force_full_refresh:
        description: 'Force complete data refresh'
        required: false
        default: 'false'
      target_regions:
        description: 'Target regions (comma-separated)'
        required: false
        default: 'london,southeast,southwest'

env:
  RAILWAY_DATABASE_URL: ${{ secrets.RAILWAY_DATABASE_URL }}
  COMPANIES_HOUSE_API_KEY: ${{ secrets.COMPANIES_HOUSE_API_KEY }}
  ONS_API_KEY: ${{ secrets.ONS_API_KEY }}
  GOOGLE_DRIVE_CREDENTIALS: ${{ secrets.GOOGLE_DRIVE_CREDENTIALS }}
  MAPBOX_ACCESS_TOKEN: ${{ secrets.MAPBOX_ACCESS_TOKEN }}

jobs:
  data-extraction:
    runs-on: ubuntu-latest
    strategy:
      matrix:
        data_source: [ons_demographics, companies_house, land_registry, transport]
      fail-fast: false
    
    steps:
    - name: Checkout Data Ingestion Repository
      uses: actions/checkout@v4
    
    - name: Setup Python Environment
      uses: actions/setup-python@v4
      with:
        python-version: '3.11'
        cache: 'pip'
    
    - name: Install Dependencies
      run: |
        pip install -r requirements.txt
    
    - name: Setup Google Drive Authentication
      run: |
        echo '${{ secrets.GOOGLE_DRIVE_CREDENTIALS }}' > credentials.json
    
    - name: Extract Data Source
      run: |
        python pipelines/daily_uk_data_pipeline.py \
          --data-source ${{ matrix.data_source }} \
          --regions ${{ github.event.inputs.target_regions || 'london,southeast,southwest' }} \
          --upload-to-drive true \
          --validate-quality true
    
    - name: Upload Extraction Logs
      if: always()
      uses: actions/upload-artifact@v4
      with:
        name: extraction-logs-${{ matrix.data_source }}
        path: logs/
        retention-days: 7

  data-processing:
    needs: data-extraction
    runs-on: ubuntu-latest
    
    steps:
    - name: Checkout Repository
      uses: actions/checkout@v4
    
    - name: Setup Python Environment
      uses: actions/setup-python@v4
      with:
        python-version: '3.11'
        cache: 'pip'
    
    - name: Install Dependencies
      run: |
        pip install -r requirements.txt
    
    - name: Download Extraction Logs
      uses: actions/download-artifact@v4
      with:
        pattern: extraction-logs-*
        path: logs/
    
    - name: Process and Harmonize Data
      run: |
        python processors/data_harmonizer.py \
          --input-drive-folder raw_data \
          --output-drive-folder processed \
          --railway-database-url ${{ env.RAILWAY_DATABASE_URL }} \
          --generate-ml-features true
    
    - name: Update Railway Database
      run: |
        python integrations/railway_postgres_manager.py \
          --operation bulk_update \
          --data-source processed \
          --enable-spatial-indexing true
    
    - name: Generate Analytics Cache
      run: |
        python pipelines/analytics_cache_pipeline.py \
          --railway-database-url ${{ env.RAILWAY_DATABASE_URL }} \
          --cache-frameworks huff,reilly,mci,location_allocation \
          --upload-cache-drive true

  monitoring-and-reporting:
    needs: data-processing
    runs-on: ubuntu-latest
    if: always()
    
    steps:
    - name: Checkout Repository
      uses: actions/checkout@v4
    
    - name: Setup Python Environment
      uses: actions/setup-python@v4
      with:
        python-version: '3.11'
    
    - name: Install Dependencies
      run: |
        pip install -r requirements.txt
    
    - name: Run Pipeline Health Check
      run: |
        python monitoring/pipeline_health_monitor.py \
          --railway-database-url ${{ env.RAILWAY_DATABASE_URL }} \
          --check-data-freshness true \
          --validate-coverage true \
          --generate-report true
    
    - name: Generate Daily Report
      run: |
        python monitoring/data_quality_reporter.py \
          --railway-database-url ${{ env.RAILWAY_DATABASE_URL }} \
          --upload-report-drive true \
          --send-email-summary ${{ secrets.NOTIFICATION_EMAIL }}
    
    - name: Send Success Notification
      if: success()
      run: |
        echo "✅ Daily UK Data Pipeline Completed Successfully" >> pipeline_summary.txt
        echo "Date: $(date)" >> pipeline_summary.txt
        echo "Regions: ${{ github.event.inputs.target_regions || 'london,southeast,southwest' }}" >> pipeline_summary.txt
    
    - name: Send Failure Alert
      if: failure()
      run: |
        echo "❌ Daily UK Data Pipeline Failed" >> pipeline_failure.txt
        echo "Date: $(date)" >> pipeline_failure.txt
        echo "Check logs for details" >> pipeline_failure.txt
```

---

## 🎯 **INTEGRATION WITH MAIN PLATFORM**

### **Connection Points:**
1. **Railway PostgreSQL**: Same database, enhanced with data ingestion
2. **FastAPI Backend**: Enhanced endpoints with fresh data
3. **ML Training**: Automated model updates with new data
4. **Analytics**: Pre-computed frameworks for instant responses

### **Data Flow:**
```
GitHub: Data-ingestion-Maplytics
    ↓ (Extract & Process)
Google Drive: 100GB Data Lake
    ↓ (Clean & Harmonize)
Railway PostgreSQL: Enhanced Data
    ↓ (Serve & Analyze)
Your FastAPI Platform: Real-time Analytics
```

This architecture gives you enterprise-grade data ingestion while keeping your £20-40/month costs!