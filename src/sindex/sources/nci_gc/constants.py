GRAPHQL_URL = "https://general.datacommons.cancer.gov/v1/graphql/"
STUDY_WEB_BASE_URL = "https://general.datacommons.cancer.gov/#/study"

GRAPHQL_HEADERS = {
    "Content-Type": "application/json",
    "Accept": "*/*",
}

DEFAULT_BATCH_SIZE = 1000
DEFAULT_TIMEOUT = 120

ALL_STUDY_FIELDS = """
    phs_accession
    study_name
    study_acronym
    study_description
    short_description
    study_external_url
    primary_investigator_name
    primary_investigator_email
    co_investigator_name
    co_investigator_email
    bioproject_accession
    funding_agency
    funding_source_program_name
    grant_id
    organism_species
    adult_or_childhood_study
    data_access_level
    number_of_participants
    number_of_samples
    study_data_types
    file_types_and_format
    size_of_data_being_uploaded
    acl
    study_access
    authz
    study_version
    role_or_affiliation
    title
    first_name
    middle_name
    last_name
    suffix
    email
    crdc_id
"""
