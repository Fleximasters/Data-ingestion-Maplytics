#!/usr/bin/env python3
"""
Google Drive Data Lake Manager
Cost-optimized 100GB storage for UK location intelligence
Integrates with Railway PostgreSQL and GitHub Actions
"""

import os
import pandas as pd
import pickle
import json
import io
import logging
from datetime import datetime, timedelta
from pathlib import Path
from typing import Dict, List, Optional, Tuple, Union
from dataclasses import dataclass
import tempfile
import shutil

# Google API imports
from googleapiclient.discovery import build
from googleapiclient.http import MediaFileUpload, MediaIoBaseDownload
from google.auth.transport.requests import Request
from google_auth_oauthlib.flow import InstalledAppFlow
from googleapiclient.errors import HttpError

# Data processing
import pyarrow as pa
import pyarrow.parquet as pq
from concurrent.futures import ThreadPoolExecutor, as_completed
import hashlib

# Setup logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

@dataclass
class FileMetadata:
    """File metadata for tracking and versioning"""
    filename: str
    file_id: str
    size_bytes: int
    upload_time: datetime
    checksum: str
    data_type: str
    region: Optional[str] = None
    record_count: Optional[int] = None
    columns: Optional[List[str]] = None

class GoogleDriveDataLake:
    """
    Enterprise Google Drive Data Lake Manager
    Handles 100GB storage with versioning, compression, and parallel processing
    """
    
    # Google Drive API scopes
    SCOPES = [
        'https://www.googleapis.com/auth/drive.file',
        'https://www.googleapis.com/auth/drive.metadata'
    ]
    
    # Supported file types for compression
    COMPRESSIBLE_TYPES = {
        '.csv': 'gzip',
        '.json': 'gzip', 
        '.parquet': 'snappy'  # Parquet has built-in compression
    }
    
    def __init__(self, credentials_path: str = 'credentials.json', 
                 token_path: str = 'token.pickle'):
        """
        Initialize Google Drive Data Lake
        
        Args:
            credentials_path: Path to Google API credentials JSON
            token_path: Path to store authentication token
        """
        self.credentials_path = credentials_path
        self.token_path = token_path
        self.service = self._authenticate()
        self.folder_structure = self._setup_folder_structure()
        self.metadata_cache = {}
        
        logger.info("✅ Google Drive Data Lake initialized")
    
    def _authenticate(self):
        """Authenticate with Google Drive API"""
        creds = None
        
        # Load existing token
        if os.path.exists(self.token_path):
            try:
                with open(self.token_path, 'rb') as token:
                    creds = pickle.load(token)
                logger.info("📁 Loaded existing Google Drive credentials")
            except Exception as e:
                logger.warning(f"Failed to load token: {e}")
        
        # If no valid credentials, run authentication flow
        if not creds or not creds.valid:
            if creds and creds.expired and creds.refresh_token:
                try:
                    creds.refresh(Request())
                    logger.info("🔄 Refreshed Google Drive credentials")
                except Exception as e:
                    logger.warning(f"Failed to refresh credentials: {e}")
                    creds = None
            
            if not creds:
                if not os.path.exists(self.credentials_path):
                    raise FileNotFoundError(
                        f"Google Drive credentials not found at {self.credentials_path}. "
                        f"Download from Google Cloud Console and place at this path."
                    )
                
                flow = InstalledAppFlow.from_client_secrets_file(
                    self.credentials_path, self.SCOPES)
                creds = flow.run_local_server(port=0)
                logger.info("🔐 Completed Google Drive authentication")
            
            # Save credentials for next time
            with open(self.token_path, 'wb') as token:
                pickle.dump(creds, token)
        
        return build('drive', 'v3', credentials=creds)
    
    def _setup_folder_structure(self) -> Dict[str, str]:
        """Setup organized folder structure in Google Drive"""
        
        folders = {
            'root': 'Maplytics-Data-Lake',
            'raw': 'Raw-Data-Ingestion', 
            'processed': 'Processed-Data',
            'ml_models': 'ML-Models',
            'analytics_cache': 'Analytics-Cache',
            'reports': 'Pipeline-Reports',
            'backups': 'Database-Backups',
            'archive': 'Archived-Data'
        }
        
        folder_ids = {}
        
        # Create root folder first
        root_id = self._create_folder_if_not_exists(folders['root'])
        folder_ids['root'] = root_id
        
        # Create subfolders
        for folder_key, folder_name in folders.items():
            if folder_key != 'root':
                folder_id = self._create_folder_if_not_exists(
                    folder_name, parent_id=root_id
                )
                folder_ids[folder_key] = folder_id
                
                # Create date-based subfolders for raw and processed data
                if folder_key in ['raw', 'processed']:
                    today = datetime.now().strftime('%Y-%m-%d')
                    date_folder_id = self._create_folder_if_not_exists(
                        today, parent_id=folder_id
                    )
                    folder_ids[f'{folder_key}_today'] = date_folder_id
        
        logger.info(f"📁 Setup {len(folder_ids)} Google Drive folders")
        return folder_ids
    
    def _create_folder_if_not_exists(self, folder_name: str, 
                                   parent_id: Optional[str] = None) -> str:
        """Create Google Drive folder if it doesn't exist"""
        
        # Search for existing folder
        query = f"name='{folder_name}' and mimeType='application/vnd.google-apps.folder'"
        if parent_id:
            query += f" and '{parent_id}' in parents"
        query += " and trashed=false"
        
        try:
            results = self.service.files().list(q=query).execute()
            items = results.get('files', [])
            
            if items:
                logger.info(f"📁 Found existing folder: {folder_name}")
                return items[0]['id']
            
            # Create new folder
            folder_metadata = {
                'name': folder_name,
                'mimeType': 'application/vnd.google-apps.folder'
            }
            if parent_id:
                folder_metadata['parents'] = [parent_id]
            
            folder = self.service.files().create(
                body=folder_metadata, 
                fields='id'
            ).execute()
            
            folder_id = folder.get('id')
            logger.info(f"✅ Created folder: {folder_name} ({folder_id})")
            return folder_id
            
        except HttpError as e:
            logger.error(f"Error creating folder {folder_name}: {e}")
            raise
    
    def upload_dataset(self, df: pd.DataFrame, filename: str, 
                      folder_type: str = 'processed',
                      region: Optional[str] = None,
                      data_type: str = 'general',
                      compress: bool = True) -> FileMetadata:
        """
        Upload pandas DataFrame to Google Drive with optimization
        
        Args:
            df: DataFrame to upload
            filename: Name for the file (without extension)
            folder_type: Target folder type
            region: Optional region identifier
            data_type: Type of data (for metadata)
            compress: Whether to compress the file
            
        Returns:
            FileMetadata object with upload details
        """
        
        # Choose optimal format
        if len(df) > 100000 or compress:
            file_extension = '.parquet'
            mime_type = 'application/octet-stream'
        else:
            file_extension = '.csv'
            mime_type = 'text/csv'
        
        full_filename = f"{filename}{file_extension}"
        
        # Create temporary file
        with tempfile.NamedTemporaryFile(delete=False, suffix=file_extension) as temp_file:
            temp_path = temp_file.name
            
            try:
                # Save dataset
                if file_extension == '.parquet':
                    df.to_parquet(temp_path, index=False, compression='snappy')
                else:
                    df.to_csv(temp_path, index=False)
                
                # Calculate checksum
                file_checksum = self._calculate_checksum(temp_path)
                file_size = os.path.getsize(temp_path)
                
                # Upload to Google Drive
                file_metadata = {
                    'name': full_filename,
                    'parents': [self.folder_structure[folder_type]]
                }
                
                media = MediaFileUpload(
                    temp_path,
                    mimetype=mime_type,
                    resumable=True
                )
                
                # Upload with progress tracking
                file_obj = self.service.files().create(
                    body=file_metadata,
                    media_body=media,
                    fields='id'
                ).execute()
                
                file_id = file_obj.get('id')
                
                # Create metadata object
                metadata = FileMetadata(
                    filename=full_filename,
                    file_id=file_id,
                    size_bytes=file_size,
                    upload_time=datetime.now(),
                    checksum=file_checksum,
                    data_type=data_type,
                    region=region,
                    record_count=len(df),
                    columns=list(df.columns)
                )
                
                # Save metadata
                self._save_file_metadata(metadata, folder_type)
                
                logger.info(
                    f"✅ Uploaded {full_filename}: {len(df):,} records, "
                    f"{file_size/1024/1024:.1f}MB"
                )
                
                return metadata
                
            finally:
                # Clean up temporary file
                if os.path.exists(temp_path):
                    os.unlink(temp_path)
    
    def download_dataset(self, filename: str, 
                        folder_type: str = 'processed') -> pd.DataFrame:
        """Download dataset from Google Drive"""
        
        # Find file
        query = f"name='{filename}' and '{self.folder_structure[folder_type]}' in parents and trashed=false"
        results = self.service.files().list(q=query).execute()
        items = results.get('files', [])
        
        if not items:
            # Try with different extensions
            for ext in ['.parquet', '.csv']:
                full_filename = f"{filename}{ext}" if not filename.endswith(ext) else filename
                query = f"name='{full_filename}' and '{self.folder_structure[folder_type]}' in parents and trashed=false"
                results = self.service.files().list(q=query).execute()
                items = results.get('files', [])
                if items:
                    filename = full_filename
                    break
        
        if not items:
            raise FileNotFoundError(f"Dataset {filename} not found in {folder_type}")
        
        file_id = items[0]['id']
        file_name = items[0]['name']
        
        # Download file
        request = self.service.files().get_media(fileId=file_id)
        file_io = io.BytesIO()
        downloader = MediaIoBaseDownload(file_io, request)
        
        done = False
        while not done:
            status, done = downloader.next_chunk()
        
        file_io.seek(0)
        
        # Read based on file type
        if file_name.endswith('.parquet'):
            df = pd.read_parquet(file_io)
        elif file_name.endswith('.csv'):
            df = pd.read_csv(file_io)
        else:
            raise ValueError(f"Unsupported file format: {file_name}")
        
        logger.info(f"✅ Downloaded {file_name}: {len(df):,} records")
        return df
    
    def sync_database_backup(self, database_url: str, 
                           backup_name: str = None) -> FileMetadata:
        """Create and upload database backup to Google Drive"""
        
        import subprocess
        
        if not backup_name:
            backup_name = f"railway_backup_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
        
        backup_filename = f"{backup_name}.sql"
        
        # Create temporary backup file
        with tempfile.NamedTemporaryFile(delete=False, suffix='.sql') as temp_file:
            temp_path = temp_file.name
        
        try:
            # Create database dump
            dump_command = f'pg_dump "{database_url}" -f "{temp_path}"'
            result = subprocess.run(
                dump_command, 
                shell=True, 
                capture_output=True, 
                text=True
            )
            
            if result.returncode != 0:
                raise Exception(f"Database backup failed: {result.stderr}")
            
            # Upload to Google Drive
            file_metadata = {
                'name': backup_filename,
                'parents': [self.folder_structure['backups']]
            }
            
            media = MediaFileUpload(
                temp_path,
                mimetype='application/sql',
                resumable=True
            )
            
            file_obj = self.service.files().create(
                body=file_metadata,
                media_body=media,
                fields='id'
            ).execute()
            
            file_id = file_obj.get('id')
            file_size = os.path.getsize(temp_path)
            file_checksum = self._calculate_checksum(temp_path)
            
            # Create metadata
            metadata = FileMetadata(
                filename=backup_filename,
                file_id=file_id,
                size_bytes=file_size,
                upload_time=datetime.now(),
                checksum=file_checksum,
                data_type='database_backup'
            )
            
            logger.info(f"✅ Database backup uploaded: {backup_filename} ({file_size/1024/1024:.1f}MB)")
            return metadata
            
        finally:
            # Clean up
            if os.path.exists(temp_path):
                os.unlink(temp_path)
    
    def upload_ml_model(self, model_path: str, model_name: str, 
                       model_type: str = 'xgboost',
                       performance_metrics: Dict = None) -> FileMetadata:
        """Upload trained ML model to Google Drive"""
        
        if not os.path.exists(model_path):
            raise FileNotFoundError(f"Model file not found: {model_path}")
        
        # Create model package with metadata
        model_package_name = f"{model_name}_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
        
        with tempfile.TemporaryDirectory() as temp_dir:
            package_path = os.path.join(temp_dir, f"{model_package_name}.zip")
            
            # Create zip package
            import zipfile
            with zipfile.ZipFile(package_path, 'w', zipfile.ZIP_DEFLATED) as zip_file:
                # Add model file
                zip_file.write(model_path, os.path.basename(model_path))
                
                # Add metadata
                metadata = {
                    'model_name': model_name,
                    'model_type': model_type,
                    'created_date': datetime.now().isoformat(),
                    'performance_metrics': performance_metrics or {},
                    'original_filename': os.path.basename(model_path)
                }
                
                metadata_json = json.dumps(metadata, indent=2)
                zip_file.writestr('metadata.json', metadata_json)
            
            # Upload package
            file_metadata = {
                'name': f"{model_package_name}.zip",
                'parents': [self.folder_structure['ml_models']]
            }
            
            media = MediaFileUpload(
                package_path,
                mimetype='application/zip',
                resumable=True
            )
            
            file_obj = self.service.files().create(
                body=file_metadata,
                media_body=media,
                fields='id'
            ).execute()
            
            file_id = file_obj.get('id')
            file_size = os.path.getsize(package_path)
            file_checksum = self._calculate_checksum(package_path)
            
            # Create metadata
            upload_metadata = FileMetadata(
                filename=f"{model_package_name}.zip",
                file_id=file_id,
                size_bytes=file_size,
                upload_time=datetime.now(),
                checksum=file_checksum,
                data_type=f'ml_model_{model_type}'
            )
            
            logger.info(f"✅ ML model uploaded: {model_package_name}.zip ({file_size/1024/1024:.1f}MB)")
            return upload_metadata
    
    def get_storage_analytics(self) -> Dict[str, any]:
        """Get comprehensive storage usage analytics"""
        
        analytics = {
            'total_files': 0,
            'total_size_bytes': 0,
            'folders': {},
            'data_types': {},
            'recent_uploads': [],
            'storage_usage_percent': 0
        }
        
        # Analyze each folder
        for folder_name, folder_id in self.folder_structure.items():
            if folder_name.endswith('_today'):
                continue
                
            query = f"'{folder_id}' in parents and trashed=false"
            results = self.service.files().list(
                q=query,
                fields='files(id,name,size,createdTime,mimeType)'
            ).execute()
            
            files = results.get('files', [])
            folder_size = sum(int(f.get('size', 0)) for f in files if f.get('size'))
            
            analytics['folders'][folder_name] = {
                'file_count': len(files),
                'size_bytes': folder_size,
                'size_mb': folder_size / 1024 / 1024
            }
            
            analytics['total_files'] += len(files)
            analytics['total_size_bytes'] += folder_size
            
            # Track recent uploads
            for file in files:
                analytics['recent_uploads'].append({
                    'name': file['name'],
                    'folder': folder_name,
                    'size_mb': int(file.get('size', 0)) / 1024 / 1024,
                    'created': file.get('createdTime'),
                    'type': file.get('mimeType')
                })
        
        # Sort recent uploads
        analytics['recent_uploads'].sort(
            key=lambda x: x['created'] or '', reverse=True
        )
        analytics['recent_uploads'] = analytics['recent_uploads'][:20]
        
        # Calculate storage usage (assuming 100GB Google Drive)
        total_gb = analytics['total_size_bytes'] / 1024 / 1024 / 1024
        analytics['total_size_gb'] = total_gb
        analytics['storage_usage_percent'] = (total_gb / 100) * 100  # 100GB limit
        
        logger.info(
            f"📊 Storage: {analytics['total_files']} files, "
            f"{total_gb:.2f}GB used ({analytics['storage_usage_percent']:.1f}%)"
        )
        
        return analytics
    
    def cleanup_old_files(self, folder_type: str = 'archive', 
                         days_old: int = 90) -> int:
        """Clean up old files to free storage space"""
        
        cutoff_date = datetime.now() - timedelta(days=days_old)
        deleted_count = 0
        
        # Find old files
        query = f"'{self.folder_structure[folder_type]}' in parents and trashed=false"
        results = self.service.files().list(
            q=query,
            fields='files(id,name,createdTime)'
        ).execute()
        
        files = results.get('files', [])
        
        for file in files:
            if file.get('createdTime'):
                # Parse creation time
                created_time = datetime.fromisoformat(
                    file['createdTime'].replace('Z', '+00:00')
                ).replace(tzinfo=None)
                
                if created_time < cutoff_date:
                    # Delete old file
                    try:
                        self.service.files().delete(fileId=file['id']).execute()
                        deleted_count += 1
                        logger.info(f"🗑️ Deleted old file: {file['name']}")
                    except Exception as e:
                        logger.warning(f"Failed to delete {file['name']}: {e}")
        
        logger.info(f"✅ Cleaned up {deleted_count} old files")
        return deleted_count
    
    def _calculate_checksum(self, file_path: str) -> str:
        """Calculate MD5 checksum for file integrity"""
        hash_md5 = hashlib.md5()
        with open(file_path, "rb") as f:
            for chunk in iter(lambda: f.read(4096), b""):
                hash_md5.update(chunk)
        return hash_md5.hexdigest()
    
    def _save_file_metadata(self, metadata: FileMetadata, folder_type: str):
        """Save file metadata for tracking and cataloging"""
        
        metadata_dict = {
            'filename': metadata.filename,
            'file_id': metadata.file_id,
            'size_bytes': metadata.size_bytes,
            'upload_time': metadata.upload_time.isoformat(),
            'checksum': metadata.checksum,
            'data_type': metadata.data_type,
            'region': metadata.region,
            'record_count': metadata.record_count,
            'columns': metadata.columns
        }
        
        # Save to local cache
        self.metadata_cache[metadata.file_id] = metadata_dict
        
        # Also save as JSON file in Google Drive
        metadata_filename = f"{metadata.filename}_metadata.json"
        metadata_json = json.dumps(metadata_dict, indent=2, default=str)
        
        file_metadata = {
            'name': metadata_filename,
            'parents': [self.folder_structure[folder_type]]
        }
        
        media = MediaFileUpload(
            io.StringIO(metadata_json),
            mimetype='application/json',
            resumable=False
        )
        
        try:
            self.service.files().create(
                body=file_metadata,
                media_body=media
            ).execute()
        except Exception as e:
            logger.warning(f"Failed to save metadata for {metadata.filename}: {e}")

# Utility functions for easy access
def upload_dataframe_to_drive(df: pd.DataFrame, filename: str, 
                            folder_type: str = 'processed',
                            credentials_path: str = 'credentials.json') -> str:
    """Quick function to upload DataFrame to Google Drive"""
    
    drive_manager = GoogleDriveDataLake(credentials_path)
    metadata = drive_manager.upload_dataset(df, filename, folder_type)
    return metadata.file_id

def download_dataframe_from_drive(filename: str, 
                                folder_type: str = 'processed',
                                credentials_path: str = 'credentials.json') -> pd.DataFrame:
    """Quick function to download DataFrame from Google Drive"""
    
    drive_manager = GoogleDriveDataLake(credentials_path)
    return drive_manager.download_dataset(filename, folder_type)

if __name__ == "__main__":
    # Example usage
    drive_manager = GoogleDriveDataLake()
    
    # Test upload
    test_df = pd.DataFrame({
        'company_name': ['Test Company 1', 'Test Company 2'],
        'postcode': ['E1 6AN', 'SW1A 1AA'],
        'latitude': [51.5074, 51.4994],
        'longitude': [-0.1278, -0.1347]
    })
    
    metadata = drive_manager.upload_dataset(
        test_df, 
        'test_companies', 
        folder_type='processed'
    )
    
    print(f"✅ Test upload complete: {metadata.filename}")
    
    # Test download
    downloaded_df = drive_manager.download_dataset('test_companies')
    print(f"✅ Test download complete: {len(downloaded_df)} records")
    
    # Storage analytics
    analytics = drive_manager.get_storage_analytics()
    print(f"📊 Storage usage: {analytics['total_size_gb']:.2f}GB")