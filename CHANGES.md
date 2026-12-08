# Change Log

## v2.2.3

Fixes sensor authentication to the st2 API by using only the configured API key. The sensor container's temporary auth token expires and caused 401 errors on long running sensors.

## v2.2.2

Fixes the payload format of batched result records.

## v2.2.1

Allows servicely_* parameters to be passed through to any action that declares them as a parameter.

## v2.2.0

Batches large list results when sending them back to Servicely. Batching is optional via a `batch_size` parameter on the queue payload: when supplied and if exceeded, the result is posted as a header record followed by the list in batches of `batch_size`. When `batch_size` is not supplied, the full result is posted as a single record.

## v2.1.0

Adds optional per-server tuning to the queue sensor: configurable poll_interval and a process_one flag that serializes processing to a single task at a time. Supports running a fast processing server alongside the default one off the same pack.

## v2.0.2

Fixes Subject field override for mulitple-input actions

## v2.0.1

Adds override for Subject field when sending Input payload back to Servicely

## v2.0.0

Adds C_parent field to top level of response payloads.

## v1.0.8

Updates pack config to handle list of connections to poll multiple Servicely instances at once.
Updates actions to handle new pack config and params.
Adds StackStorm hostname and Servicely Queue Name as top level fields in response payload.

## v1.0.7

Removes environment-specific servicely token key name and associated logic.

## v1.0.6

Updates pack config to use dynamic queue endpoint and updates all action files accordingly.

## v1.0.5

Added error handling that gets sent back to Servicely for async tasks.

## v1.0.4

Added ability to override the Servicely instance that results are being delivered to. Did specific token look ups for added security.
Updated actions get method to send data directly to Servicely.

## v1.0.3

Fixes group of exec params to be Watchman-specific to not interfere with other actions.

## v1.0.2

Added new actions to get all available actions and all the information needed to run those actions from Servicely.

## v1.0.1

Added three new actions to handle integration with Watchman for groups, computers, and alerts.

## v1.0.0

Added two sensors and triggers that monitor the queue and execution sync and async actions after they are published on the Servicely Queue.
