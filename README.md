## SMT Kafka Lab

### Download maven 

https://maven.apache.org/download.cgi
https://dlcdn.apache.org/maven/maven-3/3.9.11/binaries/apache-maven-3.9.11-bin.zip

```
C:\tools\apache-maven-3.9.11
```
Thêm Maven vào PATH : 
```
C:\tools\apache-maven-3.9.11\bin
```

Build JAR 

```
cd D:\workspace\java\kafka-connect-smt
mvn clean package
```

### Co the dung trigger 

```sql
-- Tạo function để bỏ qua update nếu là placeholder
CREATE OR REPLACE FUNCTION skip_debezium_unavailable()
RETURNS TRIGGER AS $$
BEGIN
    -- Kiểm tra từng CLOB column
    IF NEW.resume = '__debezium_unavailable_value' THEN
        NEW.resume := OLD.resume;  -- Giữ giá trị cũ
    END IF;
    
    IF NEW.description = '__debezium_unavailable_value' THEN
        NEW.description := OLD.description;
    END IF;
    
    -- Thêm các CLOB columns khác nếu có
    
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

-- Apply cho tất cả tables cần thiết
CREATE TRIGGER prevent_unavailable_lob_update
    BEFORE INSERT OR UPDATE ON table_name
    FOR EACH ROW
    EXECUTE FUNCTION skip_debezium_unavailable();
```