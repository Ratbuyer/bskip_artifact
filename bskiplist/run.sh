numactl --interleave=all ./ycsb /home/yluo460/uniform/loada_unif_int.dat /home/yluo460/uniform/txnsa_unif_int.dat 128 100000000
numactl --interleave=all ./ycsb /home/yluo460/uniform/loadb_unif_int.dat /home/yluo460/uniform/txnsb_unif_int.dat 128 100000000
numactl --interleave=all ./ycsb /home/yluo460/uniform/loadc_unif_int.dat /home/yluo460/uniform/txnsc_unif_int.dat 128 100000000
numactl --interleave=all ./ycsb /home/yluo460/uniform/loade_unif_int.dat /home/yluo460/uniform/txnse_unif_int.dat 128 100000000

numactl --interleave=all ./ycsb /home/yluo460/zipfian/loada_unif_int.dat /home/yluo460/zipfian/txnsa_unif_int.dat 128 100000000
numactl --interleave=all ./ycsb /home/yluo460/zipfian/loadb_unif_int.dat /home/yluo460/zipfian/txnsb_unif_int.dat 128 100000000
numactl --interleave=all ./ycsb /home/yluo460/zipfian/loadc_unif_int.dat /home/yluo460/zipfian/txnsc_unif_int.dat 128 100000000
numactl --interleave=all ./ycsb /home/yluo460/zipfian/loade_unif_int.dat /home/yluo460/zipfian/txnse_unif_int.dat 128 100000000