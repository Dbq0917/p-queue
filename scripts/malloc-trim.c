#include <stdlib.h>
#include <malloc.h>
#include <node_api.h>

static napi_value TrimMemory(napi_env env, napi_callback_info info) {
	(void)env;
	(void)info;
	malloc_trim(0);
	return NULL;
}

static napi_value Init(napi_env env, napi_value exports) {
	napi_property_descriptor descriptor = {
		"trim",
		NULL,
		TrimMemory,
		NULL,
		NULL,
		NULL,
		napi_default,
		NULL,
	};

	napi_define_properties(env, exports, 1, &descriptor);
	return exports;
}

NAPI_MODULE(pqueue_batch_malloc_trim, Init)
