# -*- meson-indent-basic: 8 -*-

# These build and boot VMs, so only run them when asked to.
add_test_setup('default',
               exclude_suites : ['integration'],
               is_default : true)

# See README.md.
foreach target : ['noble', 'resolute', 'chimera']
        test('integration-' + target,
             find_program('run.sh'),
             args : [target],
             suite : 'integration',
             is_parallel : false,
             # Building the image for the first time is slow. The script has its
             # own timeout for the tests themselves.
             timeout : 0)
endforeach
