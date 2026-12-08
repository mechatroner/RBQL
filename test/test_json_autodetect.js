const os = require('os');
const path = require('path');
const fs = require('fs');
const stream = require('stream');

const autodetect_json_dataset = require('../rbql-js/autodetect_json_dataset.js');
const test_common = require('./test_common.js');
const cli_parser = require('../rbql-js/cli_parser.js');


const script_dir = __dirname;

var debug_mode = false;
let num_json_tests_executed = 0;


function test_basic_single_object() {
    let root = {
        "foobar_ds": [
            {"foo": 1, "bar": 2},
            {"foo": 3, "bar": 5}
        ]
    };
    let [dataset_path, _dataset_size] = autodetect_json_dataset.autodetect_dataset(root, 2);
    test_common.assert_arrays_are_equal(["foobar_ds"], dataset_path);
    test_common.assert_equal(4, _dataset_size);
}



function process_test_case(test_case) {
    let test_name = test_case['test_name'];
    if (debug_mode) {
        console.log("test_name:" + test_name);
    }
    let root = test_case['root'];
    let expected_dataset_path = test_case['expected_dataset_path'];
    let min_dataset_size = test_common.get_default(test_case, 'min_dataset_size', 10);
    let [dataset_path, _dataset_size] = autodetect_json_dataset.autodetect_dataset(root, min_dataset_size);
    if (expected_dataset_path === null) {
        test_common.assert_equal(null, dataset_path);
    } else {
        test_common.assert_arrays_are_equal(expected_dataset_path, dataset_path);
    }
    num_json_tests_executed++;
}


function test_json_scenarios() {
    let tests_file_path = 'json_autodetect_unit_tests.json';
    let tests = JSON.parse(fs.readFileSync(tests_file_path, 'utf8'));
    let filtered_tests = tests.filter(t => test_common.get_default(t, 'skip_others', false));
    if (filtered_tests.length) {
        console.log('Using filtered tests');
        tests = filtered_tests;
    }
    for (let test_case of tests) {
        let flaky_repeat_count = test_common.get_default(test_case, 'flaky_repeat_count', 1);
        for (let i = 0; i < flaky_repeat_count; i++) {
            process_test_case(test_case);
        }
    }
    console.log(`Number of json json tests executed: ${num_json_tests_executed}`)
}


function test_everything() {
    test_basic_single_object();
    test_json_scenarios();
}


function main() {
    console.log('Starting JS JSON unit tests');

    var scheme = {
        '--dbg': {'boolean': true, 'help': 'Run tests in debug mode (require worker template from a tmp module file)'}
    };
    var args = cli_parser.parse_cmd_args(process.argv, scheme);

    debug_mode = args['dbg'];
    test_common.set_debug_mode(debug_mode);

    test_everything();
    console.log('Finished JS JSON unit tests');
}


main();
