for d in "uniform" "zipfian"
do
    for w in "a" "c"
    do
        binary=./ycsb
        load_file=/home/yluo460/$d/load${w}_unif_int.dat
        run_file=/home/yluo460/$d/txns${w}_unif_int.dat
        for t in 1 2 4 8 16
        do
            numactl -N 1 -m 1 $binary $load_file $run_file $t 100000000
        done
        numactl -N 1,2 -m 1,2 $binary $load_file $run_file 32 100000000
        numactl --interleave=all $binary $load_file $run_file 64 100000000
    done
done