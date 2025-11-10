.PHONY: bundle
bundle:
	zip -v -r9 jobs.zip ./jobs/
	zip -v -r9 utility_class.zip ./utility_class/
	zip -v -r9 map_class.zip ./map_class/
	mkdir s3_deployment
	mkdir s3_deployment/library
	mv jobs.zip ./s3_deployment/library/jobs.zip
	mv utility_class.zip ./s3_deployment/library/utility_class.zip
	mv map_class.zip ./s3_deployment/library/map_class.zip
	cp asl-etl-framework-init-ocsf-conversion.py ./s3_deployment/library/asl-etl-framework-init-ocsf-conversion.py
	mkdir jars
	cd jars && curl -O https://repo1.maven.org/maven2/com/mysql/mysql-connector-j/8.0.32/mysql-connector-j-8.0.32.jar
	cp -r ./jars ./s3_deployment/library
	mkdir s3_deployment/config
	mkdir s3_deployment/config/mapping
	mkdir s3_deployment/config/metadata
	cp -r ../sample_config_files/config/mapping/* s3_deployment/config/mapping/
	cp -r ../sample_config_files/config/metadata/s3_access_log_metadata.csv s3_deployment/config/metadata/s3_access_log_metadata.csv

.PHONY: clean
clean:
	rm -rf s3_deployment
	rm -rf jars
	rm -rf ../sample_config_files/config/metadata/s3_access_log_metadata.csv