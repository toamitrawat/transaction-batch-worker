# CSV Configuration Guide

## Overview

The Transaction Batch Worker supports flexible CSV processing through configurable properties, allowing you to handle different file formats without code changes.

## Configuration Properties

### CSV Configuration (`csv.*`)

| Property | Type | Default | Description |
|----------|------|---------|-------------|
| `csv.delimiter` | String | `"#"` | Field separator character |
| `csv.skip-header` | Boolean | `true` | Skip first row as header |
| `csv.expected-field-count` | Integer | `8` | Expected fields per record |

### Configuration Examples

#### Hash-Delimited Files (Default)
```yaml
csv:
  delimiter: "#"
  skip-header: true
  expected-field-count: 8
```

#### Comma-Separated Values (CSV)
```yaml
csv:
  delimiter: ","
  skip-header: true
  expected-field-count: 8
```

#### Pipe-Separated Values (PSV)
```yaml
csv:
  delimiter: "|"
  skip-header: false    # Process all rows
  expected-field-count: 8
```

#### Tab-Separated Values (TSV)
```yaml
csv:
  delimiter: "\t"
  skip-header: true
  expected-field-count: 8
```

#### Custom Delimiter
```yaml
csv:
  delimiter: ";"        # Any single character
  skip-header: true
  expected-field-count: 8
```

## File Format Examples

### Hash-Delimited (Default)
```
customerId#trans_num#transaction_id#transaction_date#withdrawal_amount#deposit_amount#transaction_type#balance
673440#245894#MGEIQ3RW9Q#2021-12-23#4459.12#3011.44#CREDIT#70945.54
401004#747963#Q2M88DH64S#2022-11-11#8775.47#1224.05#DEBIT#41002.02
```

### Comma-Separated
```
customerId,trans_num,transaction_id,transaction_date,withdrawal_amount,deposit_amount,transaction_type,balance
673440,245894,MGEIQ3RW9Q,2021-12-23,4459.12,3011.44,CREDIT,70945.54
401004,747963,Q2M88DH64S,2022-11-11,8775.47,1224.05,DEBIT,41002.02
```

### Pipe-Separated
```
customerId|trans_num|transaction_id|transaction_date|withdrawal_amount|deposit_amount|transaction_type|balance
673440|245894|MGEIQ3RW9Q|2021-12-23|4459.12|3011.44|CREDIT|70945.54
401004|747963|Q2M88DH64S|2022-11-11|8775.47|1224.05|DEBIT|41002.02
```

## Header Row Handling

### Skip Header (Default)
```yaml
csv:
  skip-header: true
```
- First row is treated as header and skipped
- Processing starts from second row
- Automatically detects header based on field content

### Process All Rows
```yaml
csv:
  skip-header: false
```
- All rows are processed as data
- No header detection or skipping
- Use when files don't have headers

## Field Count Validation

### Standard 8-Field Format
```yaml
csv:
  expected-field-count: 8
```

### Custom Field Count
```yaml
csv:
  expected-field-count: 10  # For files with additional fields
```

**Behavior:**
- Records with fewer fields are logged and skipped
- Records with more fields are processed (extra fields ignored)
- Maintains data integrity during processing

## Environment-Specific Configuration

### Development Environment
```yaml
# application-dev.yml
csv:
  delimiter: ","
  skip-header: true
  expected-field-count: 8
  
logging:
  level:
    com.transaction.batch.worker.batch: DEBUG  # Detailed CSV processing logs
```

### Production Environment
```yaml
# application-prod.yml
csv:
  delimiter: "#"
  skip-header: true
  expected-field-count: 8
  
logging:
  level:
    com.transaction.batch.worker.batch: INFO   # Less verbose logging
```

### Testing Environment
```yaml
# application-test.yml
csv:
  delimiter: "|"
  skip-header: false
  expected-field-count: 6     # Simplified test data
```

## Dynamic Configuration

### Runtime Configuration Changes
You can override properties at startup:

```bash
# Change delimiter to comma
java -jar app.jar --csv.delimiter=","

# Disable header skipping
java -jar app.jar --csv.skip-header=false

# Custom field count
java -jar app.jar --csv.expected-field-count=10
```

### Docker Environment Variables
```bash
docker run -e CSV_DELIMITER="," \
           -e CSV_SKIP_HEADER=true \
           -e CSV_EXPECTED_FIELD_COUNT=8 \
           transaction-batch-worker
```

## Validation and Error Handling

### Field Count Validation
```
WARN - Skipping incomplete record 123: expected 8 fields, got 6
```

### Delimiter Detection
- Automatically logs the configured delimiter
- Helps debugging format mismatches

### Header Detection
```
DEBUG - Skipped header row for partition 1
```

## Performance Considerations

### Memory Usage
- Field count affects memory per record
- Higher field counts require more heap space
- Monitor JVM memory with custom field counts

### Processing Speed
- Delimiter parsing speed varies by character
- Simple delimiters (`,`, `|`, `#`) are fastest
- Complex patterns may impact performance

## Migration Guide

### From Fixed Delimiter to Configurable

1. **Backup Current Configuration**
   ```yaml
   # Save current settings
   csv:
     delimiter: "#"  # Your current delimiter
   ```

2. **Test with Sample Data**
   ```bash
   # Test with small dataset first
   java -jar app.jar --csv.delimiter="," --spring.profiles.active=test
   ```

3. **Gradual Rollout**
   - Deploy to development environment
   - Validate processing with real data
   - Roll out to production

### Changing Delimiters

1. **Update Configuration**
   ```yaml
   csv:
     delimiter: ","  # New delimiter
   ```

2. **Verify Data Format**
   - Ensure S3 files match new delimiter
   - Check header row format if applicable

3. **Monitor Processing**
   - Watch for field count warnings
   - Verify successful record processing

## Troubleshooting

### Common Issues

#### Wrong Delimiter
```
WARN - Skipping incomplete record: expected 8 fields, got 1
```
**Solution:** Check `csv.delimiter` matches file format

#### Header Not Skipped
```
WARN - Invalid date format in record, skipping: transaction_date
```
**Solution:** Set `csv.skip-header=true`

#### Field Count Mismatch
```
WARN - Skipping incomplete record: expected 8 fields, got 10
```
**Solution:** Adjust `csv.expected-field-count`

### Debug Configuration

Enable detailed logging:
```yaml
logging:
  level:
    com.transaction.batch.worker.batch.S3CsvItemReader: DEBUG
    com.transaction.batch.worker.batch.TransactionItemProcessor: DEBUG
```

### Validation Commands

```bash
# Check current configuration
curl http://localhost:8085/actuator/configprops | jq '.csv'

# Test with different delimiter
java -jar app.jar --csv.delimiter="," --logging.level.com.transaction.batch.worker.batch=DEBUG
```

This configurable approach ensures your application can adapt to different CSV formats without code changes, making it more flexible and maintainable in production environments.