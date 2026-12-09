select country_code, country_name, continent_code
from {{ silver_source('countries') }}
