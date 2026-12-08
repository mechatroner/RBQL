//  JSON Autodetection algorithm for small files, such as vscode docs - "big" files should always be streams anyway because they won't fit in the memory:
//  -- Determine if we have a single object or a stream. We can try to load the whole file as json it should fail fast if it is not a single object.
//  ---- Failure - stream
//  ------ Use stream iterator
//  ---- Success - single object
//  ------ Check if the root object is array.
//  -------- Yes - array
//  ---------- Use streaming iterator in unwrap mode or nested iterator
//  -------- No - object
//  ---------- Apply nested dataset autodetection algorithm (see below)
//
//
// MVP version of dataset autodetection algorithm - we will not try to autodetect kv - datasets instead we adopt the following rules:
// The dataset root must always be an array.
// A subarray can't be a dataset.
// The array must be 2 dimensional i.e. array with primitive elements doesn't count.
// If the array has array elements - they must all be of the same length. (This might be optional actually - in csv we allow variable-length rows although not for autodetection!)
// Number of different attrs must be at least 2.
// On tie - two or more non-nested arrays - select one that maximizes the expression: Min(10, num_common_attrs) * num_entries.
//

function is_primitive(target) {
    return target !== Object(target);
}


function collect_key_paths(object_root) {
    // Invariant: object_root - is always an object (it is not a primitive and not an array).
    // Perhaps more depply nested keys should be accounted with a discount weight i.e. consider giving preference shallow datasets over deeply nested.
    let result = [];
    for (let [key, val] of Object.entries(object_root)) {
        if (is_primitive(val) || Array.isArray(val)) {
            // Arrays inside a record is also a valid SQL db concept, but the array itself is a single column (unless unnested).
            // Therefore we count arrays only once for the purpose of the dataset weight estimation.
            result.push([key]);
        } else {
            let sub_key_paths = collect_key_paths(object_root);
            for (let key_path of sub_key_paths) {
                result.push([key].concat(key_path));
            }
        }
    }
    return result;
}


const max_row_size_dataset_weight_multiplier = 7; // Since we can't highlight and query very wide dataset efficiently (e.g. datasets of ml features or embeddings) we limit the width multiplier factor.

function handle_array(root, min_dataset_size) {
    let two_dim_array_row_length = 0;
    let key_frequency_stats = null;
    let first = true;
    if (root.length < min_dataset_size) {
        // For CSV we also don't autodetect datasets (without explicit .csv extension) if they are too small.
        return [null, -1];
    }
    for (let child of root) {
        if (is_primitive(child)) {
            return [null, -1]; // Dataset root array must be 2 dimensional i.e. it can't have primitive elements.
        }
        if (first) {
            if (Array.isArray(child)) {
                two_dim_array_row_length = child.length;
            } else {
                key_frequency_stats = new Map();
            }
            first = false;
        }
        if (two_dim_array_row_length) {
            if (!Array.isArray(child)) {
                // We don't allow mixed-row datasets for autodetection i.e. rows must be all arrays or all objects.
                return [null, -1];
            }
            if (child.length != two_dim_array_row_length) {
                // Subarrays must be all of the same length (for the purpose of autodetection).
                return [null, -1];
            }
        }
        if (key_frequency_stats !== null) {
            if (Array.isArray(child)) {
                // We don't allow mixed-row datasets for autodetection i.e. rows must be all arrays or all objects.
                return [null, -1];
            }
            let key_paths = collect_key_paths(child);
            for (let kp of key_paths) {
                let kp_signature = kp.join('\t'); // Technically keys can also contain tab, so it could skew the stats a bit, but it is not a big deal since autodetection is best effort anyway.
                let existing_frequency = key_frequency_stats.has(kp_signature) ? key_frequency_stats.get(kp_signature) : 0;
                key_frequency_stats.set(kp_signature, existing_frequency + 1);
            }
        }
    }
    if (two_dim_array_row_length > 1) {
        // We are not intrested in single-element array case because it is trivial essentially 1-d and also non-highlightable.
        // What if we have a 2d array of objects? Do we highlight the whole object with the same color? I guess so, but for RBQL it doesn't matter.
        let dataset_weight = root.length * Math.min(two_dim_array_row_length, max_row_size_dataset_weight_multiplier);
        return [[], dataset_weight];
    }
    if (key_frequency_stats !== null) {
        let kv_pairs = Array.from(key_frequency_stats);
        if (kv_pairs.length <= 1) {
            // We are not intrested in single-attribute case because it is trivial essentially 1-d and also non-highlightable.
        }
        kv_pairs.sort((a, b) => b[1] - a[1]);
        let dataset_weight = 0;
        kv_pairs[0][1] = kv_pairs[1][1]; // If we have a single very frequent element e.g. 1000x repeat it should only contribute as much as the second most frequent.
        for (let kv_pair of kv_pairs) {
            if (kv_pair[1] < min_dataset_size) {
                break;
            }
            dataset_weight += kv_pair[1];
        }
        if (!dataset_weight) {
            return [null, -1];
        }
        return [[], dataset_weight];
    }
    return [null, -1]; // Should never happen
}


function autodetect_dataset(root, min_dataset_size) { // Returns (dataset_path, dataset_size) pair.
    // Autodetection algorithm is best effort but it is guaranteed to be deterministic.
    if (is_primitive(root)) {
        return [null, -1];
    } else if (Array.isArray(root)) {
        return handle_array(root, min_dataset_size);
    }
    let best_path = null;
    let best_size = -1;
    for (let [key, val] of Object.entries(root)) {
        let [current_path, current_size] = autodetect_dataset(val, min_dataset_size);
        if (current_size >= best_size) {
            // Object.entries() order is guaranteed to be deterministic so we don't bother with optimization on what happens if 2 datasets have exactly equal weights.
            continue;
        }
        best_path = [key].concat(current_path);
        best_size = current_size;
    }
    return [best_path, best_size];
}

module.exports.autodetect_dataset = autodetect_dataset;
