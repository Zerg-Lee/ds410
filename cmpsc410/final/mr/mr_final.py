from mrjob.job import MRJob

class Fbfinal(MRJob):
    def mapper(self,key,line):
        datas = line.split(" ")
        if datas[0]=="":
            pass
        else:
            if len(datas) > 1:
                yield datas[0],[1,0]
                yield datas[1],[0,1]
   
    def combiner(self,key,values):
        left =0
        right =0
        for v in values:
            left = left +v[0]
            right = right +v[1]
        yield key,[left,right]

    def reducer(self,key,values):
        left =0
        right =0
        for v in values:
            left = left +v[0]
            right = right +v[1]
        if left+right>=3:
            yield key,[left,right]
   
if __name__ == '__main__':
    Fbfinal.run()

