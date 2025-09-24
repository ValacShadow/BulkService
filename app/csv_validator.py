import pandas as pd
import io
import re
from typing import List, Dict, Tuple
from .models import ValidationError, ValidationResponse

class CSVValidator:
    REQUIRED_FIELDS = {'name', 'address'}
    PHONE_PATTERN = re.compile(r'^\+?1?\d{9,15}$')
    
    @classmethod
    def validate_phone(cls, phone: str) -> bool:
        """Validate phone number format"""
        if not phone:
            return True
        cleaned = re.sub(r'[\s\-\(\)]', '', str(phone))
        return bool(cls.PHONE_PATTERN.match(cleaned))
    
    @classmethod
    def validate_csv(cls, content: bytes, max_rows: int = 20) -> ValidationResponse:
        """Validate CSV content using pandas"""
        errors = []
        total_rows = 0
        
        try:
            # Try different encodings
            for encoding in ['utf-8', 'latin-1', 'cp1252']:
                try:
                    df = pd.read_csv(io.BytesIO(content), encoding=encoding)
                    break
                except UnicodeDecodeError:
                    continue
            else:
                raise ValueError("Unable to decode CSV file. Please check encoding.")
            
            total_rows = len(df)
            
            # Normalize column names
            df.columns = df.columns.str.strip().str.lower()
            
            # Check required columns
            missing_cols = cls.REQUIRED_FIELDS - set(df.columns)
            if missing_cols:
                errors.append(ValidationError(
                    error=f"Missing required columns: {', '.join(missing_cols)}"
                ))
                return ValidationResponse(valid=False, errors=errors, total_rows=0)
            
            # Check row limit
            if total_rows > max_rows:
                errors.append(ValidationError(
                    error=f"Too many rows: {total_rows}. Maximum allowed: {max_rows}"
                ))
            
            # Validate each row
            for idx, row in df.iterrows():
                row_num = idx + 2  # Account for header row
                
                # Check required fields
                for field in cls.REQUIRED_FIELDS:
                    if pd.isna(row[field]) or str(row[field]).strip() == '':
                        errors.append(ValidationError(
                            row=row_num,
                            field=field,
                            error="Required field is empty"
                        ))
                   
            
            return ValidationResponse(
                valid=len(errors) == 0,
                errors=errors,
                total_rows=total_rows
            )
            
        except Exception as e:
            errors.append(ValidationError(error=f"CSV parsing error: {str(e)}"))
            return ValidationResponse(valid=False, errors=errors, total_rows=0)
    
    @classmethod
    def parse_csv(cls, content: bytes) -> Tuple[List[Dict], str]:
        """Parse CSV and return list of dictionaries and hash"""
        import hashlib
        
        # Calculate hash for idempotency
        csv_hash = hashlib.sha256(content).hexdigest()
        
        # Parse CSV
        df = pd.read_csv(io.BytesIO(content))
        df.columns = df.columns.str.strip().str.lower()
        
        # Convert to list of dicts
        records = []
        for idx, row in df.iterrows():
            record = {
                'row': idx + 2,
                'name': str(row['name']).strip(),
                'address': str(row['address']).strip(),
                'phone': str(row.get('phone', '')).strip() if not pd.isna(row.get('phone')) else None
            }
            records.append(record)
        
        return records, csv_hash