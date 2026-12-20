 .. Licensed to the Apache Software Foundation (ASF) under one
    or more contributor license agreements.  See the NOTICE file
    distributed with this work for additional information
    regarding copyright ownership.  The ASF licenses this file
    to you under the Apache License, Version 2.0 (the
    "License"); you may not use this file except in compliance
    with the License.  You may obtain a copy of the License at

 ..   http://www.apache.org/licenses/LICENSE-2.0

 .. Unless required by applicable law or agreed to in writing,
    software distributed under the License is distributed on an
    "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
    KIND, either express or implied.  See the License for the
    specific language governing permissions and limitations
    under the License.

Hugging Face connection
=======================

The hook uses the Airflow connection type ``huggingface`` and defaults to
connection ID ``huggingface_default``. Put the Hub access token in the password
field, labeled **Access token** in the connection form. Host, schema, port,
and login are hidden. Extra fields are not used for authentication.

The hook creates a cached ``HfApi`` client and uses it for Hub metadata,
publication lookup, and ``whoami()`` connection testing. A successful
connection test confirms that the token authenticates; it does not check
access to a particular dataset or repository.

If the default connection is absent, or the connection has no password, the
hook checks ``HF_TOKEN`` and then ``HF_HUB_TOKEN``. An explicitly named
non-default connection that cannot be resolved raises Airflow's
connection-not-found exception. Public Hub operations can run without a token;
Hugging Face Job methods fail before making an API call if no token is found.

Public dataset loads can use anonymous access, but passing a token can provide
better rate limits on the Hugging Face Hub. Private or gated reads need a token
with read permission. Publishing needs write permission to the target
repository. Prefer separate least-privilege tokens and store them in an Airflow
secrets backend or encrypted connection. Do not put tokens in DAG code or
operator parameters. The provider does not log token values; Airflow masks the
connection password in its normal logging paths.
